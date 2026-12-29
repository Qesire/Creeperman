"""Project paid search cards into a bounded, exact-origin probe queue.

An unseen public domain gets only a low-volume feed policy. Neither a card
nor the existence of a working page authorizes a year or an approval.
"""
import ctypes
from dataclasses import replace
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
import json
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
DDL = """
CREATE TABLE IF NOT EXISTS origins(domain TEXT PRIMARY KEY,host,provider UNIQUE,first_seen,search,card);
CREATE TABLE IF NOT EXISTS prospects(url TEXT PRIMARY KEY,domain,search,card,score,at,state,due,tries,detail,updated);
CREATE INDEX IF NOT EXISTS selectable ON prospects(state,due,score);
CREATE TABLE IF NOT EXISTS seen_search(n INTEGER PRIMARY KEY,digest);
CREATE TABLE IF NOT EXISTS events(url TEXT PRIMARY KEY,at REAL,provider,search,card);
CREATE TABLE IF NOT EXISTS rules(url TEXT PRIMARY KEY,sha,version,rule,task,created);
"""
YEAR = re.compile(r"(?<![0-9])(?:199[6-9]|200[01])(?![0-9])")
LIST = re.compile(r"links?|webliograph|web\s*sites?|bookmark|directory|resources|hotlist|guide|www sites|"
                  r"www page|cool site|site of|awards?|web ?pick|liens|enlaces|リンク|書籤|网址|網頁",re.I)
REJECT = re.compile(r"(?i)\b(?:shop|cart|checkout|signup|register|unsubscribe|captcha|forum|"
                    r"payment|casino|poker|betting|proxies|proxy|porn|xxx|nudes|download|api|torrent|"
                    r"wp-admin|accounts?|redirect|contact|upload|comment|members?|search|mailman|nsfw)\b")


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


def rank(card):
    url = card["url"]
    if not address(card):
        return 0
    p = urlsplit(url)
    doc = card["original"]
    if url!=doc.get("URL",doc.get("url")) or REJECT.search(url) or len(p.path)>200:
        return 0
    title = str(doc.get("Title",doc.get("title","")))[:260]
    text = " ".join(str(doc.get(k,""))[:550] for k in ("Snippet","Description","extract","snippet","content"))
    if (re.search(r"(?<!\d)(?:199[0-5]|20(?:0[2-9]|[1-3][0-9]))(?!\d)",title) and not YEAR.search(title)):
        return 0
    if REJECT.search(title) or re.search(r"(?i)\.(?:css|js|rss|xml|json|tar|webp|mp4|png|avi|txt)$",p.path):
        return 0
    item = p.path+" "+title
    years = YEAR.search(item)
    listing = LIST.search(item)
    other = YEAR.search(text)
    if not (listing and (years or other or LIST.search(p.path) and
                           re.search(r"\.html?$",p.path,re.I)) or
            years and LIST.search(text) and re.search(r"review|newsletter|guide|resource|directory",title,re.I)):
        return 0
    exact = re.search(r"(?i)\b(?:last (?:modified|updated|revised)|as of|stand|updated on)\b.{0,32}(?:199[6-9]|200[01])\b",text)
    return 5*bool(years)+5*bool(listing)+2*bool(other)+int(bool(LIST.search(p.path)))+8*bool(exact)


def priority(card,row):
    """A search year can buy a probe, never a host-year award."""
    score=rank(card)
    if score or not address(card):
        return score
    url=card["url"]
    doc=card["original"]
    if url!=doc.get("URL",doc.get("url")):
        return 0
    title=str(doc.get("Title",doc.get("title","")))[:260]
    path=urlsplit(url).path
    if REJECT.search(url+" "+title) or len(path)>200:
        return 0
    # The same listing evidence gets the same priority on all providers.
    if not YEAR.search(row["effective_query"]):
        return 0
    snippet=str(doc.get("Snippet",doc.get("content","")))[:550]
    if re.search(r"(?<!\d)(?:199[0-5]|20(?:0[2-9]|[1-3][0-9]))(?!\d)",title+" "+path+" "+snippet):
        return 0
    historic=bool(re.search(r"(?i)\.s?html?$",path))
    titled=bool(re.search(r"(?i)\b(?:links|resources|bookmarks|hotlist|web sites|directories|linkliste|enlaces|liens)\b",title))
    hints=bool(re.search(r"(?i)last\s+(updated|modified|revised)|links checked|links verified",snippet))
    if titled and (historic or LIST.search(path) or hints):
        return 8 if hints else 6
    if historic and hints and (LIST.search(snippet) or LIST.search(title)):
        return 6
    if LIST.search(path+" "+title) and (historic or titled or LIST.search(path)):
        return 5
    return 0


def prior_domains():
    initial = decode((H/"initial.json").read_bytes())
    hosts = set(initial["hosts"])
    earlier = H/"earlier-publishers.json"
    if earlier.exists():
        hosts.update(json.loads(earlier.read_bytes()))
    return {domain(host) for host in hosts}


def collect(db):
    initial = decode((H/"initial.json").read_bytes())
    old = prior_domains()
    start = db.execute("SELECT coalesce(max(n)+1,0) FROM seen_search").fetchone()[0]
    count = 0
    for n,row,cards in engine.bound_cards(H,engine.INDEX,start):
        require(row["start"]>=initial["at"],"pre-campaign search")
        for j,card in enumerate(cards):
            score = priority(card,row)
            if score<=0:
                continue
            url = address(card)
            host = urlsplit(url).hostname
            site = domain(host)
            if not site or site in old:
                continue
            count += db.execute("""INSERT INTO prospects VALUES(?,?,?,?,?,?,'new',0,0,'',?)
                      ON CONFLICT(url) DO UPDATE SET score=excluded.score
                      WHERE state IN ('new','retry') AND excluded.score>score""",
                      (url,site,n,j,score,row["at"],time.time())).rowcount
        db.execute("INSERT INTO seen_search VALUES(?,?)",(n,row["sha256"]))
    return count


def check(row,*,before_probe=False):
    i = row["search"]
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
    require(site not in prior_domains() and name not in old["providers"],
            "excluded prior domain")
    for provider,policy in hub.providers.items():
        if any(domain(h)==site for h in policy["hosts"]):
            if name!=provider or policy["hosts"]!=[host]:
                return None
    with database(DB,write=True) as db:
        if db.execute("SELECT 1 FROM origins WHERE domain=?",(site,)).fetchone() is None:
            # Bound work by concurrent readers and the existing origin clocks.
            # Adding a different publisher does not consume this one's allowance.
            db.execute("INSERT INTO origins VALUES(?,?,?,?,?,?)",
                (site,host,name,time.time(),row["search"],row["card"]))
        if db.execute("SELECT host FROM origins WHERE domain=?",(site,)).fetchone()[0]!=host:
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


def update(row, state, detail="", delay=0):
    with database(DB,write=True) as db:
        db.execute("UPDATE prospects SET state=?,tries=tries+1,detail=?,due=?,updated=? WHERE url=?",
                   (state,str(detail)[:160],time.time()+delay,time.time(),row["url"]))


def enough_for_original(remaining,grant):
    # One probe and one physical delivery must both fit. Once an original is
    # queued it takes precedence over any further probes on this publisher.
    count,volume = remaining
    return count>=2*grant["requests_max"] and volume>=2*grant["bytes_max"]


def access(hub, row, name):
    from .directory_stock import effective_remaining
    url = row["url"]
    key = "learned-"+fingerprint(url)
    hub._learned_indexes[key]=url
    reader = directory_feed.Index(hub,INDEXES,key,name)
    reader.limits = replace(reader.limits,timeout=min(12,reader.limits.timeout))
    if reader.review.exists():
        update(row,"blocked","provider policy")
        return
    if not reader.snapshot.exists():
        now=time.time()
        grant=hub.discovery["providers"][name]
        with portal.readonly(hub.path) as db:
            room=effective_remaining(hub,db,now,name)
            queued=db.execute("""SELECT 1 FROM tasks WHERE provider=? AND state IN
                        ('READY','LEASED','DEFERRED') LIMIT 1""",(name,)).fetchone()
        if queued or not enough_for_original(room,grant):
            span=hub.providers[name]["window_seconds"]
            delay=45 if queued and enough_for_original(room,grant) else max(20,span-now%span+2)
            with database(DB,write=True) as db:
                db.execute("""UPDATE prospects SET state='retry',detail='original_reserved',
                            due=?,updated=? WHERE url=?""",(now+delay,now,url))
            return
    if not reader.snapshot.exists() and not reader.read(acquire=True):
        reason = getattr(reader,"wait_reason","deferred")
        delay = max(60,float(getattr(reader,"wait",0) or 0),min(3600,40*2**min(6,row["tries"])))
        blocked = reader.review.exists() or reason in ("robots_denied","robots_disallowed")
        update(row,"blocked" if blocked or row["tries"]>=5 else "retry",reason,delay)
        return
    with portal.readonly(hub.path) as db:
        raw,proof = directory_replay.verified_page(db,decode(reader.snapshot.read_bytes()))
    require(proof["provider"]==name and proof["url"]==url,"foreign probe")
    update(row,"paid",proof["sha256"])


def choose_probes(db,now):
    # Collapse by publisher before the batch limit. Reserve part of each pass
    # for recent discoveries, leaving the remaining slots to evidence quality.
    return db.execute("""WITH ranked AS (
             SELECT p.*,o.domain IS NULL AS unseen,
                    row_number() OVER (PARTITION BY p.domain ORDER BY score DESC,tries,at DESC,url) AS pos
             FROM prospects p LEFT JOIN origins o USING(domain)
             WHERE state IN ('new','retry') AND due<=?
          ), origins_queue AS (
             SELECT *,row_number() OVER (ORDER BY unseen DESC,at DESC,score DESC,url) AS age_rank
             FROM ranked WHERE pos=1
          )
          SELECT * FROM origins_queue ORDER BY (age_rank<=2) DESC,score DESC,unseen DESC,tries,at DESC,url
          LIMIT 96""",(now,)).fetchall()


def pass_once(owner=None):
    require(shutil.disk_usage(H).free>4<<30,"controller reserve")
    with database(DB,schema=DDL,write=True) as db:
        db.execute("CREATE TABLE IF NOT EXISTS builds(label PRIMARY KEY,at)")
        if db.execute("INSERT OR IGNORE INTO builds VALUES('publisher-fair-v4',?)",(time.time(),)).rowcount:
            db.execute("UPDATE prospects SET score=0 WHERE state IN ('new','retry')")
            # Re-index original cards after extending snippet support. Preserve
            # their actual discovery time, even when the ranking changes.
            db.execute("""UPDATE prospects SET state='filtered',detail='out of scope after rank change'
                          WHERE state='retry' AND detail='ValueError:unverified source card'""")
            db.execute("DELETE FROM seen_search")
        added = collect(db)
        if db.execute("INSERT OR IGNORE INTO builds VALUES('separate-rank-and-proof-v1',?)",(time.time(),)).rowcount:
            db.execute("""UPDATE prospects SET state='paid' WHERE state='review_error'
                        AND detail='ValueError:unverified source card'""")
        db.execute("""UPDATE prospects SET state='blocked' WHERE state='retry' AND detail IN
                    ('robots_denied','robots_disallowed','ValueError:non-public source address')""")
        db.execute("""UPDATE prospects SET state='filtered',detail='no directory indication'
                      WHERE state IN ('new','retry') AND score=0""")
        rows=choose_probes(db,time.time())
    if rows:
        owner = owner or Flow(H/"flow")
        hub = owner.index()
        deadline = time.monotonic()+70
        hub.directory_registry.refresh(hub)
        seen,granted,staged = set(),[],{}
        for row in rows:
            if time.monotonic()>deadline or len(granted)>=min(8,hub.limits.connections) or paused():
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
            if paused():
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
        return dict(added=added,states=dict(db.execute("SELECT state,count(*) FROM prospects GROUP BY state")))


def paused():
    return any(Path(k).exists() for k in ("PAUSE-directory","STOP-directory"))


def main():
    if not paused():
        with collector_lock(H/"probe"):
            print(json.dumps(pass_once()),flush=True)
