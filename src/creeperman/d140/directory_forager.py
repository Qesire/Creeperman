"""Project paid search cards into a bounded, exact-origin probe queue.

An unseen public domain gets only a low-volume feed policy. Neither a card
nor the existence of a working page authorizes a year or an approval.
"""
import ctypes
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import replace
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
import json
import logging
from pathlib import Path
import re
import shutil
import time
from urllib.parse import urlsplit

from ..locking import collector_lock
from . import directory_engine as engine, directory_feed, directory_replay, portal
from .common import database, decode, fingerprint, require, save, wire
from .directory_edition_flow import Flow
from .directory_growth import public

H = engine.HOME
DB = H/"candidates.sqlite"
INDEXES = H/"paid"
FRONTIER = Path("state/frontier/frontier.sqlite")
DDL = """
CREATE TABLE IF NOT EXISTS origins(domain TEXT PRIMARY KEY,host,provider UNIQUE,first_seen,search,card);
CREATE TABLE IF NOT EXISTS prospects(url TEXT PRIMARY KEY,domain,search,card,score,at,state,due,tries,detail,updated);
CREATE INDEX IF NOT EXISTS selectable ON prospects(state,due,score);
CREATE TABLE IF NOT EXISTS seen_search(n INTEGER PRIMARY KEY,digest);
CREATE TABLE IF NOT EXISTS screening(n INTEGER PRIMARY KEY,digest,version,outcomes);
CREATE TABLE IF NOT EXISTS events(url TEXT PRIMARY KEY,at REAL,provider,search,card);
CREATE TABLE IF NOT EXISTS rules(url TEXT PRIMARY KEY,sha,version,rule,task,created);
CREATE TABLE IF NOT EXISTS peer_scans(parent TEXT PRIMARY KEY,version,digest,attempt,sha,reported,proposals);
CREATE TABLE IF NOT EXISTS peer_links(url TEXT PRIMARY KEY,domain UNIQUE,parent,packet,card,
                                      first_parent,first_packet,first_card,first_seen);
"""
YEAR = re.compile(r"(?<![0-9])(?:199[6-9]|200[01])(?![0-9])")
SCREEN = "publisher-fair-v10"
LIST = re.compile(r"links?|webliograph|web\s*sites?|bookmark|director(?:y|ies|io)|resources|hotlist|guide|"
                  r"www sites|www page|cool site|site of|awards?|web ?pick|webwatch|member sites|best sites|"
                  r"liens|signets|annuaire|sites (?:préférés|recommandés)|verzeichnis|verweise|surftipps|"
                  r"favoriten|enlaces|recursos|sitios|siti utili|collegamenti|risorse|ligações|internetgids|"
                  r"new (?:web)?sites|virtual library|site du (?:jour|mois)|liste de sites|web awards|web review|"
                  r"website der woche|internettipps|member sites|lista de sites|site[s]? recommandés|"
                  r"favorieten|nuttige|リンク|ブックマーク|ホームページ集|サイト|관련사이트|링크|"
                  r"書籤|书签|网址|網頁|網址|網路資源|网络资源|网站|網站|好站|站点|連結|链接",re.I)
# Select public documents only. A discussion of payments or an account in
# the title is not an instruction to access a transactional URL.
ACTION = re.compile(r"(?i)(?:^|/)(?:cart|checkout|signup|register|unsubscribe|captcha|"
                    r"payment|download|api|wp-admin|accounts?|redirect|contact|upload|"
                    r"comment|members?|search|mailman)(?:[./_-]|$)")
NON_HTML = re.compile(r"(?i)\.(?:css|js|rss|xml|json|tar|webp|mp4|png|avi|txt)$")
OTHER_YEAR = re.compile(r"(?<!\d)(?:199[0-5]|20(?:0[2-9]|[1-3][0-9]))(?!\d)")
UPDATED = re.compile(r"(?i)last (?:modified|updated|revised)|as of|stand|updated on|links (?:checked|verified)|"
                     r"mise à jour|aktualisiert|actualizado|aggiornamento|最終更新|最后更新|最後更新")


@lru_cache(maxsize=1)
def psl():
    lib = ctypes.CDLL("libpsl.so.5")
    lib.psl_builtin.restype = ctypes.c_void_p
    lib.psl_registrable_domain.argtypes = (ctypes.c_void_p,ctypes.c_char_p)
    lib.psl_registrable_domain.restype = ctypes.c_char_p
    return lib,lib.psl_builtin()


@lru_cache(maxsize=8192)
def domain(host):
    if not host or not host.isascii() or not re.fullmatch(r"[a-z0-9.-]+\.[a-z]{2,24}",host):
        return ""
    lib,ctx = psl()
    data = lib.psl_registrable_domain(ctx,host.encode())
    return data.decode() if data else ""


def address(card):
    # Keep the raw card unchanged. Probe only the same HTTPS authority and path.
    value = card["url"]
    if not isinstance(value,str) or not value.startswith(("http://","https://")):
        return None
    target = "https://"+value.split("://",1)[1]
    return target if public(value)==target else None


def assess(card, row=None):
    """One decision for projection, re-indexing and pre-probe verification."""
    url = card["url"]
    if not address(card):
        return 0, "not_public_document"
    p = urlsplit(url)
    doc = card["original"]
    if url!=doc.get("URL",doc.get("url")):
        return 0, "original_mismatch"
    if ACTION.search(p.path):
        return 0, "interactive_path"
    if NON_HTML.search(p.path):
        return 0, "unsupported_format"
    title = str(doc.get("Title",doc.get("title","")))[:260]
    text = " ".join(str(doc.get(k,""))[:550] for k in ("Snippet","Description","extract","snippet","content"))
    item = p.path+" "+title
    years, other = YEAR.search(item), YEAR.search(text)
    listing, in_path = LIST.search(item), LIST.search(p.path)
    historic = re.search(r"(?i)\.s?html?$",p.path)
    exact = any(YEAR.search(text[m.end():m.end()+36]) for m in UPDATED.finditer(text))
    if ((listing and (years or other)) or
            (years or exact) and LIST.search(text) and
            (historic or re.search(r"review|newsletter|guide|resource|directory",title,re.I))):
        return 5*bool(years)+5*bool(listing)+2*bool(other)+int(bool(in_path))+8*exact, "dated"
    # Browser exports have per-link Unix times, often no visible year.
    # A later modification timestamp affects priority, never the earlier links.
    if re.search(r"(?i)\b(?:netscape bookmark|bookmarks (?:for|from)\b|bookmarks? file|my bookmarks\b|"
                 r"bookmarks?\.html?\b|personal bookmarks|favoris de\b|lesezeichen von\b)",item):
        return 9, "export_title"
    if row and YEAR.search(row["effective_query"]) and listing and not OTHER_YEAR.search(item):
        if re.search(r"(?i)bookmark|linkliste|linkpagina|surftipps|signets|webliograph|リンク集|书签|書籤|网址|網址|"
                     r"hotlist|links collection|new links|links of|annuaire|useful links|web picks",item):
            return 5, "export_or_list_hint"
    # Only a bound search card gets the last probe tier. Its year is
    # neither a query inference nor a date for any website on the page.
    # Every bound native result that survived the access and format checks
    # is probeable. Wording, age and language only rank it. Peer leads still
    # use their own authority and replay contract (no search row).
    weak = (0.5, "public_card") if row and row.get("engine") in engine.ENGINES else None
    if row is not None:
        fields = ("Title","title","Snippet","snippet","Description","description",
                  "extract","content","Summary","summary")
        if YEAR.search(url) or any(isinstance(doc.get(k),str) and YEAR.search(doc[k]) for k in fields):
            weak = (1, "card_year")
    if OTHER_YEAR.search(item+" "+text):
        # A later snippet cannot disprove individually dated listings. Keep
        # this a low-priority search hint, never a dating rule for a child.
        if row and YEAR.search(row["effective_query"]) and listing and (historic or in_path):
            return 2, "mixed_date_list"
        return weak or (0, "outside_target_signal")
    if historic and in_path:
        return 6, "directory_file"
    if row and YEAR.search(row["effective_query"]):
        # A search year may justify a probe. Only the fetched page can
        # supply the item's actual edition or date.
        hint = UPDATED.search(text)
        if listing and (historic or in_path or hint):
            return 8 if hint else 5, "query_hint"
        if historic and hint and LIST.search(text):
            return 6, "query_hint"
    if row and YEAR.search(row["effective_query"]):
        if re.search(r"(?i)\b(?:site of (?:the )?(?:day|week|month)|cool sites?|best sites?|"
                     r"(?:web|editor.s) picks?|web awards?)\b",item):
            return 4, "dated_query_review"
        if any(YEAR.search(text[max(0,m.start()-45):m.end()+45]) for m in LIST.finditer(text)):
            return 3, "dated_snippet"
    return weak or (0, "no_date_signal" if listing else "no_directory_signal")


def rank(card):
    return assess(card)[0]


def priority(card,row):
    return assess(card,row)[0]


def prior_domains():
    initial = decode((H/"initial.json").read_bytes())
    hosts = set(initial["hosts"])
    earlier = H/"earlier-publishers.json"
    if earlier.exists():
        hosts.update(json.loads(earlier.read_bytes()))
    return {domain(host) for host in hosts}


def known_publishers():
    """Use history to order the queue. Its provenance stays in the original files."""
    old = prior_domains()
    history = H/"knowledge-hosts.json"
    if history.is_file():
        known = decode(history.read_bytes())
        require(known["schema"]=="d141.historical-hosts.v1" and known["sources"],
                "unknown historical publisher index")
        old = old | {domain(host) for host in known["hosts"]}
    return old


def collect(db, *, reindex=False):
    initial = decode((H/"initial.json").read_bytes())
    start = 0 if reindex else db.execute("SELECT coalesce(max(n)+1,0) FROM seen_search").fetchone()[0]
    count = 0
    for n,row,cards in engine.bound_cards(H,engine.INDEX,start):
        require(row["start"]>=initial["at"],"pre-campaign search")
        outcomes = {}
        def record(reason, position):
            outcomes.setdefault(reason, []).append(position)
        for j,card in enumerate(cards):
            score, reason = assess(card,row)
            if score<=0:
                record(reason,j)
                continue
            url = address(card)
            host = urlsplit(url).hostname
            site = domain(host)
            if not site:
                record("unresolved_domain",j)
                continue
            # A year-only hint may yield to the first stronger source card.
            # Never replace a strong binding, peer or completed decision.
            changed = db.execute("""INSERT INTO prospects VALUES(?,?,?,?,?,?,'new',0,0,'',?)
                      ON CONFLICT(url) DO UPDATE SET score=excluded.score,
                      search=CASE WHEN score<=1 THEN excluded.search ELSE search END,
                      card=CASE WHEN score<=1 THEN excluded.card ELSE card END,
                      at=CASE WHEN score<=1 THEN excluded.at ELSE at END
                      WHERE state IN ('new','retry') AND search IS NOT NULL AND excluded.score>score""",
                      (url,site,n,j,score,row["at"],time.time())).rowcount
            count += changed
            record(reason if changed else "already_indexed", j)
        db.execute("INSERT OR IGNORE INTO seen_search VALUES(?,?)",(n,row["sha256"]))
        require(db.execute("SELECT digest FROM seen_search WHERE n=?",(n,)).fetchone()[0]==row["sha256"],
                "replaced indexed search")
        db.execute("INSERT OR REPLACE INTO screening VALUES(?,?,?,?)",(n,row["sha256"],SCREEN,wire(outcomes)))
    return count


_peer_view = ContextVar("directory_peer_view",default=None)


@contextmanager
def checking_sources():
    """Share a first-sighting snapshot only inside one synchronous probe or review pass."""
    token = _peer_view.set({})
    try:
        yield
    finally:
        _peer_view.reset(token)


def peer_view(home,indexes,db,*,now,domain):
    from .directory_peers import PeerSearch
    cache = _peer_view.get()
    key = home,indexes,domain
    if cache is None:
        return PeerSearch(home,indexes,db,now=now,domain=domain)
    if key not in cache:
        cache[key] = PeerSearch(home,indexes,db,now=now,domain=domain)
    return cache[key]


def check(row,*,before_probe=False):
    i = row["search"]
    if i is None:
        from . import directory_peers
        with portal.readonly(DB) as db, portal.readonly(FRONTIER) as hub:
            now = time.time()
            index = peer_view(H,engine.INDEX,db,now=now,domain=domain)
            directory_peers.verify_link(H,engine.INDEX,db,hub,row,now=now,domain=domain,index=index)
        return
    idx,history,cards = next(engine.bound_cards(H,engine.INDEX,i))
    source = cards[row["card"]]
    require(i==idx and address(source)==row["url"] and history["at"]==row["at"]
            and domain(urlsplit(row["url"]).hostname)==row["domain"]
            and source["url"]==source["original"].get("URL",source["original"].get("url"))
            and (not before_probe or priority(source,history)>0),
            "unverified source card")


def register(hub, row, staged):
    """Use the same registry, history, and locked admission as existing directory providers."""
    check(row,before_probe=True)
    host = urlsplit(row["url"]).hostname
    site = row["domain"]
    name = "directory-found-"+fingerprint(site)[:14]
    registry = hub.directory_registry
    require(hub.kind=="recorded" and registry and hub.require_history,"requires recorded history")
    old = decode((H/"initial.json").read_bytes())
    # An old publisher may supply another edition. Use the existing exact
    # authority and its counters. Never create a second budget for an alias.
    matched = []
    for provider,policy in hub.providers.items():
        if any(domain(h)==site for h in policy["hosts"]):
            matched.append(provider)
    if matched:
        eligible = [p for p in matched if host in hub.providers[p]["hosts"]
                    and p in hub.discovery["providers"]]
        if len(eligible)!=1:
            return None
        name = eligible[0]
    elif name in old["providers"] or name in hub.providers:
        return None
    with database(DB,write=True) as db:
        occupied = db.execute("SELECT domain,host,provider FROM origins WHERE domain=? OR provider=?",
                              (site,name)).fetchall()
        if not occupied:
            # Bound work by concurrent readers and the existing origin clocks.
            # Adding a different publisher does not consume this one's allowance.
            db.execute("INSERT INTO origins VALUES(?,?,?,?,?,?)",
                (site,host,name,time.time(),row["search"],row["card"]))
        elif len(occupied)!=1 or tuple(occupied[0])!=(site,host,name):
            return None
    if name not in hub.providers:
        staged[name] = dict(policy=dict(hosts=[host],window_seconds=3600,
            interval_s=5,requests=18,bytes=24*2**20,adaptive=dict(initial_s=5)),
            grant=dict(bytes_max=4*2**20,requests_max=3),parallel=False)
    return name


def commit_services(hub,staged):
    if not staged:
        return
    registry=hub.directory_registry
    raw=registry.path.read_bytes()
    data=decode(raw)
    require(not staged.keys() & data["services"].keys(),"concurrent registry change")
    data["services"].update(staged)
    with database(hub.path,write=True) as db:
        registry.add(db,data["services"])
        require(registry.path.read_bytes()==raw,"registry moved")
        save(registry.path,data,replace=True)
    with database(hub.path) as db:
        registry.sync(db,hub)
    require(staged.keys()<=hub.providers.keys(),"uncommitted origins")


def update(row, state, detail="", delay=0, *, attempted=True):
    with database(DB,write=True) as db:
        db.execute("UPDATE prospects SET state=?,tries=tries+?,detail=?,due=?,updated=? WHERE url=?",
                   (state,int(attempted),str(detail)[:160],time.time()+delay,time.time(),row["url"]))


def enough_for_original(remaining,grant,original=None):
    """The lookup must leave room for one delivery. This does not reserve either."""
    count,volume = remaining
    original = original or grant
    return (count>=grant["requests_max"]+original["requests_max"]
            and volume>=grant["bytes_max"]+original["bytes_max"])


def access(hub, row, name):
    from .directory_stock import effective_remaining
    url = row["url"]
    key = "learned-"+fingerprint(url)
    hub._learned_indexes[key]=url
    reader = directory_feed.Index(hub,INDEXES,key,name)
    reader.limits = replace(reader.limits,timeout=min(12,reader.limits.timeout))
    if reader.journal.exists():
        # Deliver any interrupted receipt before checking quota for another GET.
        reader.read(acquire=False)
    if reader.review.exists():
        update(row,"blocked","provider policy")
        return
    acquire = not reader.snapshot.exists()
    if acquire:
        now=hub.clock()
        # Index.read and prepare("editionlist") can have different costs on a
        # shared provider. Live grants are already included in effective_remaining.
        probe=dict(requests_max=directory_feed.request_reservation(hub,name,directory_feed.index_requests(key)),
                   bytes_max=hub.discovery["providers"][name]["bytes_max"])
        original=dict(requests_max=directory_feed.request_reservation(hub,name,directory_feed.original_requests("editionlist")),
                      bytes_max=reader.routes[name]["bytes_max"])
        with portal.readonly(hub.path) as db:
            room=effective_remaining(hub,db,now,name)
        if not enough_for_original(room,probe,original):
            # A grant may return unused capacity before the window rolls.
            span=hub.providers[name]["window_seconds"]
            update(row,"retry","original_reserved",min(60,span-now%span+2),attempted=False)
            return
    # The Frontier alone decides capacity, turns and last-READY protection
    # inside the grant transaction. A wait is not a failed HTTP attempt.
    if acquire and not reader.read(acquire=True):
        reason = getattr(reader,"wait_reason","deferred")
        delay = max(60,float(getattr(reader,"wait",0) or 0))
        blocked = reader.review.exists() or reason in ("robots_denied","robots_disallowed")
        if not blocked and not reader.last_failure:
            update(row,"retry",reason,delay,attempted=False)
        else:
            delay=max(delay,min(3600,40*2**min(6,row["tries"])))
            update(row,"blocked" if blocked or row["tries"]>=5 else "retry",reason,delay)
        return
    with portal.readonly(hub.path) as db:
        raw,proof = directory_replay.verified_page(db,decode(reader.snapshot.read_bytes()))
    require(proof["provider"]==name and proof["url"]==url,"foreign probe")
    update(row,"paid",proof["sha256"],attempted=acquire)


def choose_probes(db,now,*,previous=()):
    # One per publisher. Reserve recent and high-ranked unseen publishers, then
    # sample an older weak card even under a continuous flood of strong ones.
    return db.execute("""WITH ranked AS (
             SELECT p.*,o.domain IS NULL AND p.domain NOT IN (SELECT value FROM json_each(?)) AS unseen,
                    row_number() OVER (PARTITION BY p.domain ORDER BY score DESC,tries,at DESC,url) AS pos
             FROM prospects p LEFT JOIN origins o USING(domain)
             WHERE state IN ('new','retry') AND score>0 AND due<=?
          ), origins_queue AS (
             SELECT *,row_number() OVER (ORDER BY unseen DESC,at DESC,score DESC,url) AS age_rank,
                    row_number() OVER (PARTITION BY unseen ORDER BY score DESC,tries,at DESC,url) AS best,
                    row_number() OVER (PARTITION BY unseen,min(score,2) ORDER BY tries,at,url) AS oldest,
                    row_number() OVER (PARTITION BY unseen,min(score,2) ORDER BY tries,at DESC,url) AS recent
             FROM ranked WHERE pos=1
          )
          SELECT * FROM origins_queue ORDER BY (unseen AND age_rank<=2 AND score>1) DESC,
              (unseen AND age_rank=1 AND score<=1) DESC,(unseen AND best=1) DESC,
              (unseen AND score<=1 AND recent=1) DESC,
              (unseen AND score<=1 AND oldest=1) DESC,(unseen AND best<=4) DESC,
              (best=1) DESC,unseen DESC,score DESC,tries,at DESC,url
          LIMIT 96""",(json.dumps(list(previous)),now)).fetchall()


def peer_pins(db):
    if not db.execute("SELECT 1 FROM sqlite_master WHERE name='peer_links'").fetchone():
        return set()
    return {v for row in db.execute("""SELECT l.parent,l.first_parent FROM peer_links l
        JOIN prospects p USING(url) WHERE p.state IN ('new','retry','paid','admitted','no_rule','covered')
        OR EXISTS(SELECT 1 FROM rules r WHERE r.url=l.url)""") for v in row}


def scan_paid():
    peers = {}
    if FRONTIER.is_file() and not paused():
        from . import directory_peers
        try:
            with database(DB,write=True) as db, portal.readonly(FRONTIER) as hub:
                peers = directory_peers.collect(H,engine.INDEX,db,hub,now=time.time(),domain=domain)
        except (OSError,ValueError,KeyError,TypeError,IndexError):
            logging.exception("Peer observations deferred")
            peers = dict(deferred=True)
    return peers


@checking_sources()
def pass_once(owner=None,*,scan=True):
    require(shutil.disk_usage(H).free>4<<30,"controller reserve")
    with database(DB,schema=DDL,write=True) as db:
        db.execute("CREATE TABLE IF NOT EXISTS builds(label PRIMARY KEY,at)")
        rebuild = db.execute("INSERT OR IGNORE INTO builds VALUES(?,?)",(SCREEN,time.time())).rowcount
        if rebuild:
            # Revisit only ranking rejections. Policy, network and evidence
            # decisions as well as retry deadlines keep their own lifetimes.
            db.execute("""UPDATE prospects SET state='new',detail='' WHERE state='filtered'
                       AND detail IN ('out of scope after rank change','no directory indication',
                                      'ValueError:unverified source card')
                       AND NOT EXISTS(SELECT 1 FROM rules WHERE rules.url=prospects.url)""")
            db.execute("""UPDATE prospects SET state='new',detail='' WHERE state='shared'
                       AND detail='another host or known provider' AND search IS NOT NULL
                       AND NOT EXISTS(SELECT 1 FROM rules WHERE rules.url=prospects.url)""")
            db.execute("""UPDATE prospects SET state='paid' WHERE state='previous'
                       AND detail='publisher present before search'""")
            db.execute("UPDATE prospects SET score=0 WHERE state IN ('new','retry') AND search IS NOT NULL")
        added = collect(db,reindex=bool(rebuild))
        if db.execute("INSERT OR IGNORE INTO builds VALUES('grant-waits-v1',?)",(time.time(),)).rowcount:
            # Restore only ungranted waits. Preserve deadlines, actual refusals
            # and any historical attempt count we cannot reconstruct.
            db.execute("""UPDATE prospects SET state='retry' WHERE state='blocked'
                       AND detail IN ('cooldown','deferred','original_reserved','provider_wait','index_turn',
                                      'no_online_capacity','buffered','backpressure','awaiting_supply','disk_pressure')""")
        if db.execute("INSERT OR IGNORE INTO builds VALUES('separate-rank-and-proof-v1',?)",(time.time(),)).rowcount:
            db.execute("""UPDATE prospects SET state='paid' WHERE state='review_error'
                        AND detail='ValueError:unverified source card'""")
        db.execute("""UPDATE prospects SET state='blocked' WHERE state='retry' AND detail IN
                    ('robots_denied','robots_disallowed','ValueError:non-public source address')""")
        db.execute("""UPDATE prospects SET state='filtered',detail='no directory indication'
                      WHERE state IN ('new','retry') AND score=0""")
    peers = scan_paid() if scan else {}
    with database(DB) as db:
        rows=choose_probes(db,time.time(),previous=known_publishers())
    if rows:
        owner = owner or Flow(H/"flow")
        hub = owner.index()
        deadline = time.monotonic()+70
        hub.directory_registry.refresh(hub)
        seen,granted,staged = set(),[],{}
        for row in rows:
            if (time.monotonic()>deadline or len(granted)>=min(8,hub.limits.connections)
                    or paused() or (H/"DRAIN").exists()):
                break
            if row["domain"] in seen:
                continue
            seen.add(row["domain"])
            try:
                provider = register(hub,row,staged)
                if provider is None:
                    update(row,"shared","another host or known provider")
                elif not provider:
                    continue
                else:
                    granted.append((row,provider))
            except (OSError,ValueError,KeyError,TypeError) as exc:
                state = ("filtered" if str(exc)=="unverified source card" else
                         "error" if row["tries"]>=3 else "retry")
                update(row,state,type(exc).__name__+":"+str(exc),600)
        # Shared registry is completely updated before starting independent origin readers.
        def read_one(args):
            row,provider = args
            if paused() or (H/"DRAIN").exists():
                return
            try:
                access(hub,row,provider)
            except (OSError,ValueError,KeyError,TypeError) as exc:
                state = "blocked" if str(exc).startswith(("blocked directory index","non-public source address")) else (
                    "error" if row["tries"]>=3 else "retry")
                update(row,state,type(exc).__name__+":"+str(exc),600)
        if granted:
            commit_services(hub,staged)
            with ThreadPoolExecutor(max_workers=len(granted)) as pool:
                list(pool.map(read_one,granted))
    with database(DB) as db:
        return dict(added=added,peers=peers,states=dict(db.execute("SELECT state,count(*) FROM prospects GROUP BY state")))


def paused():
    return any(Path(k).exists() for k in ("PAUSE-directory","STOP-directory"))


def main():
    if not paused():
        with collector_lock(H/"probe"):
            print(json.dumps(pass_once()),flush=True)
