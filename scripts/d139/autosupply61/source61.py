"""Autonomous public catalogue discovery. One bounded search per activation.
Workers continue to own metadata, OCR, provenance validation and scoring."""
import gzip,json,sqlite3,os,re,sys,shutil,time,datetime,hashlib
import stat
from collections import Counter
from contextlib import closing
from pathlib import Path
from urllib.parse import parse_qs,urlsplit,urlencode
P=Path(__file__).resolve().parent
sys.path.insert(0,str(P))
from recall_editions import publication_year,date_warnings
from recall_catalog import expand
F=P.parent
BASE=F.parent
R=BASE/'periodicals'
IA=BASE/'offline46/ia'
REG=F/'registry.sqlite3'
Q=P/'queue.sqlite3'
ORIGIN='https://archive.org/advancedsearch.php?'
CONSTRAINT='year:[1996 TO 2001] AND mediatype:texts AND NOT collection:inlibrary AND NOT collection:printdisabled AND NOT access-restricted-item:true AND NOT collection:sim_microfilm AND format:"DjVuTXT" AND '
FIELDS='identifier,title,date,year,collection,access-restricted-item,is_dark,format'
PIN='79f01ce2abdd35fc1ef4756588316d142f5158678ea3d5d80612bac55b0c976b'
DROP=Path('/etc/systemd/system/creeperman-periodicals.service.d/zz-creeperman-zz58.conf')
SCHEMA="""
CREATE TABLE editions(seq INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT UNIQUE COLLATE NOCASE NOT NULL,
series TEXT NOT NULL,query_sha256 TEXT NOT NULL,doc_index INTEGER NOT NULL,year INTEGER NOT NULL CHECK(year BETWEEN 1996 AND 2001),
date TEXT NOT NULL,alias BLOB UNIQUE, UNIQUE(query_sha256,doc_index));
CREATE TRIGGER immutable BEFORE UPDATE ON editions BEGIN SELECT RAISE(ABORT,'append only'); END;
CREATE TRIGGER no_delete BEFORE DELETE ON editions BEGIN SELECT RAISE(ABORT,'append only'); END;
CREATE TABLE searches(id INTEGER PRIMARY KEY,at INTEGER,topic TEXT,url TEXT,sha TEXT,found INTEGER,received INTEGER,added INTEGER,state TEXT,elapsed REAL);
CREATE TABLE settings(k TEXT PRIMARY KEY,v TEXT);
"""
COLS='id,series,query_sha256,doc_index,year,date,alias'
def extension():
    # Keep the D61 table, sequence and all prefix proofs. The extra guard on
    # editions also applies if D61 is restored after Windows has received rows.
    tables=['editions','win64','shelf64']
    parts=[]
    for name in tables[1:]:
        parts.append(f"""CREATE TABLE IF NOT EXISTS {name}(
            seq INTEGER PRIMARY KEY,id TEXT UNIQUE COLLATE NOCASE NOT NULL,
            series TEXT NOT NULL,query_sha256 TEXT NOT NULL,doc_index INTEGER NOT NULL,
            year INTEGER NOT NULL CHECK(year BETWEEN 1996 AND 2001),date TEXT NOT NULL,
            alias BLOB UNIQUE NOT NULL CHECK(length(alias)=16), UNIQUE(query_sha256,doc_index));""")
    for name in tables:
        conflicts=' OR '.join(
            f'EXISTS(SELECT 1 FROM {other} WHERE id=NEW.id OR alias=NEW.alias OR '
            '(query_sha256=NEW.query_sha256 AND doc_index=NEW.doc_index))'
            for other in tables if name!=other)
        parts.append(f"""CREATE TRIGGER IF NOT EXISTS exclusive64_{name}
            BEFORE INSERT ON {name} WHEN {conflicts} BEGIN SELECT RAISE(IGNORE); END;""")
    return '\n'.join(parts)+"""
    CREATE TRIGGER IF NOT EXISTS immutable64 BEFORE UPDATE ON win64
      BEGIN SELECT RAISE(ABORT,'append only'); END;
    CREATE TRIGGER IF NOT EXISTS no_delete64 BEFORE DELETE ON win64
      BEGIN SELECT RAISE(ABORT,'append only'); END;
    CREATE TRIGGER IF NOT EXISTS no_replace64 BEFORE INSERT ON win64
      WHEN EXISTS(SELECT 1 FROM win64 WHERE seq=NEW.seq OR id=NEW.id OR alias=NEW.alias
                   OR (query_sha256=NEW.query_sha256 AND doc_index=NEW.doc_index))
      BEGIN SELECT RAISE(ABORT,'append only'); END;
    CREATE TRIGGER IF NOT EXISTS dense64 AFTER INSERT ON win64
      WHEN NEW.seq != 1 + coalesce((SELECT max(seq) FROM win64 WHERE seq<>NEW.seq),0)
      BEGIN SELECT RAISE(ABORT,'sequence gap'); END;
    """
EXT=extension()
SCHEMA+=EXT

def upgrade(db):
    with db:
        db.executescript('BEGIN IMMEDIATE;\n'+EXT)
        need(db.execute('select count(*)=coalesce(max(seq),0) from win64').fetchone()[0],'sequence gap')
        need(db.execute('select count(*) from shelf64').fetchone()[0]<=2500,'unassigned overflow')
def need(v,msg):
    if not v:raise ValueError(msg)
def sha(b):return hashlib.sha256(b).hexdigest()
def tag(x):return hashlib.sha256(json.dumps(x,ensure_ascii=False,separators=(',',':')).encode()).digest()[:16]
def now():return int(time.time())
def stored(db,k,default):
    row=db.execute("SELECT v FROM settings WHERE k=?",(k,)).fetchone()
    return json.loads(row[0]) if row else default
def save(db,k,v):db.execute("INSERT OR REPLACE INTO settings VALUES(?,?)",(k,json.dumps(v)))
def create():
    # No reader observes an empty file before schema installation.
    if not Q.exists():
        tmp=P/'init.db'
        need(not tmp.is_symlink(),'temporary path')
        if tmp.exists():tmp.unlink()
        with closing(sqlite3.connect(tmp))as q:
            q.executescript(SCHEMA)
        os.link(tmp,Q)
        tmp.unlink()
    need(Q.resolve()==Q and Q.stat().st_uid==os.getuid() and Q.stat().st_mode&0o022==0,'unsafe database')
    db=sqlite3.connect(Q,timeout=4)
    db.execute('pragma trusted_schema=off')
    db.execute('pragma journal_mode=wal')
    db.execute('pragma synchronous=full')
    db.execute('pragma cache_size=-2048')
    if not db.execute("select 1 from sqlite_master where type='table' and name='win64'").fetchone():
        upgrade(db)
    return db
def connect(p,mode='ro'):
    need(p.resolve(strict=True)==p,'redirected state')
    return sqlite3.connect(p.as_uri()+'?mode='+mode,uri=True,timeout=2)
def available(db):
    with closing(connect(REG))as other:
        n=other.execute('SELECT count(*) FROM jobs').fetchone()[0]
    return 573+db.execute('SELECT count(*) FROM editions').fetchone()[0]-n

def pulse(db):
    try:
        path=P/'win64.json'
        info=path.lstat()
        if not (stat.S_ISREG(info.st_mode) and info.st_nlink==1 and
                info.st_uid==os.getuid() and stat.S_IMODE(info.st_mode)==0o600 and
                info.st_size<=8192):
            return 0,[]
        with path.open('rb') as f:
            if not os.path.samestat(info,os.fstat(f.fileno())):return 0,[]
            raw=f.read(8193)
        if len(raw)>8192:return 0,[]
        msg=json.loads(raw)
        at,seq,want=msg['at'],msg['seq'],msg['need']
        if any(type(x)!=int for x in (at,seq,want)) or not 0<=now()-at<600 or not 0<want<=1500:
            return 0,[]
        tail=db.execute('SELECT coalesce(max(seq),0) FROM win64').fetchone()[0]
        if not 0<=seq<=tail or tail-seq>=want:return 0,[]
        series=msg.get('series')
        safe=[s.lower() for s in series[:64] if isinstance(s,str) and s.isascii() and valid_series(s.lower())] if type(series)==list else []
        return want-(tail-seq),list(dict.fromkeys(safe))
    except (OSError,ValueError,KeyError,TypeError,RecursionError,AttributeError):
        return 0,[]
def allow():
    for root in (P,R,IA,F):
        if any(os.path.lexists(root/x)for x in ('pause','provider_stop')):return False
    if DROP.is_symlink() or PIN.encode() not in DROP.read_bytes():return False
    mem=next(v for v in Path('/proc/meminfo').read_text().splitlines() if v.startswith('MemAvailable:'))
    if int(mem.split()[1])<166*1024 or shutil.disk_usage(P).free<4*1024**3:return False
    for path in (REG,R/'state.sqlite3',IA/'state.sqlite3'):
        with closing(connect(path))as db:
            if db.execute("SELECT 1 FROM control WHERE name='provider_stop'").fetchone():return False
    return True
def hold(code):
    why='HTTP '+str(code)
    with (P/'provider_stop').open('x')as f:
        f.write(why+'\n');f.flush();os.fsync(f.fileno())
    for p in (R/'state.sqlite3',REG):
        with closing(connect(p,'rw'))as other,other:
            other.execute("INSERT OR IGNORE INTO control VALUES('provider_stop',?)",(why,))
def url(q,page):
    need(q.startswith(CONSTRAINT) and 1<=page<=1000 and len(q)<=3200,'query boundary')
    return ORIGIN+urlencode({'q':q,'fl[]':FIELDS,'rows':2500,'output':'json','sort[]':'identifier asc','page':page})
def parse(link):
    args=parse_qs(urlsplit(link).query)
    q=args['q'][0];p=int(args.get('page',['1'])[0])
    need(url(q,p)==link or (p==1 and url(q,p).removesuffix('&page=1')==link),'unexpected catalogue URL')
    return q,p
def ranking(history,live):
    mix={}
    for k in set(history)|set(live):
        units,seconds,urls,success,attempts=history.get(k,[0]*5)
        new=live.get(k,{})
        # Blend recent genuine URL returns with the historical catalogue.
        # The prior damps very short jobs, timeouts and single lucky successes.
        weight=(units+4*new.get('url_units',0))/(120+seconds+4*new.get('seconds',0))
        mix[k]=weight*(1+min(4,urls+new.get('urls',0))/8)
    return mix
def recipes(seed,scores):
    seeds={}
    for name,link,found in seed['query']:
        q,p=parse(link);seeds[name]=q
        if 2500*p<found:yield name,q,p+1
    # Interleave continuation, high-yield collection neighbours and unexplored regional series.
    avoid={'opensource','arxiv','ericarchive','dticarchive','pubmedcentral','digitalLibraryIndia','ciareadingroom','inlibrary'}
    ranked=sorted((k for k,v in scores.items()if v>0 and k not in avoid and
                   not k.startswith(('ia-','fav-','booksbylanguage','additional_'))and re.fullmatch('[a-zA-Z0-9][a-zA-Z0-9_-]{0,80}',k)),key=lambda k:(-scores[k],k))
    families=[
      ('directories','title:("directory" OR "buyers guide" OR "buyer\'s guide" OR "sourcebook" OR "resource guide" OR "yellow pages" OR "supplier guide" OR "web guide" OR "catalogue" OR "yearbook")'),
      ('technology','(title:("Internet" OR "online" OR "computing" OR "web" OR "Linux" OR "Macintosh" OR "PC World" OR "software") OR subject:("World Wide Web" OR "Internet directories" OR "Computer magazines"))'),
      ('regional','(title:("newsletter" OR "business journal" OR "bulletin" OR "annual report" OR "guide" OR "magazine") AND (language:(ger OR fre OR dut OR ita OR spa OR por) OR subject:("United Kingdom" OR "Australia" OR "Canada" OR "New Zealand")))'),
      ('campus','title:("alumni" OR "university" OR "student newspaper" OR "campus" OR "college news" OR "college catalog" OR "student guide" OR "student handbook")'),
      ('events','title:("festival" OR "program guide" OR "conference" OR "exhibitors" OR "trade show" OR "industry" OR "convention" OR "expo" OR "proceedings")'),
      ('media','title:("film" OR "broadcaster" OR "television" OR "music" OR "travel" OR "vacation" OR "tourism" OR "sports" OR "shopping")'),
      ('europe','title:("Informatik" OR "Verzeichnis" OR "Handbuch" OR "Jahrbuch" OR "Zeitschrift" OR "annuaire" OR "informatique" OR "directorio" OR "rivista" OR "guida" OR "tijdschrift" OR "internetgids")')]
    for n in range(6):
        y=2001-n
        if n>=3:yield 'bulletin'+str(y),seeds['bulletin01_p3'].replace('year:2001 ','year:'+str(y)+' '),1
        for i,(name,expr) in enumerate(families):
            j=(n*len(families)+i)*12
            if ranked[j:j+12]:yield 'returns',CONSTRAINT+'collection:('+' OR '.join(ranked[j:j+12])+')',1
            yield name+str(y),CONSTRAINT+f'year:{y} AND '+expr+' AND NOT collection:(arxiv OR pubmedcentral OR dticarchive OR ciareadingroom OR biostor)',1
    for y in range(2001,1995,-1):
        for month in range(1,13):
            import calendar
            start=f'{y}-{month:02d}-01';end=f'{y}-{month:02d}-{calendar.monthrange(y,month)[1]}'
            yield 'calendar-'+start,CONSTRAINT+f'date:[{start} TO {end}] AND NOT collection:(arxiv OR pubmedcentral OR dticarchive OR ciareadingroom OR biostor)',1
def valid_series(s):
    return bool(re.fullmatch('[a-z0-9][a-z0-9_-]{0,80}',s) and s not in {
        'and','or','not','opensource','arxiv','pubmedcentral','digitallibraryindia',
        'ciareadingroom','inlibrary','printdisabled','sim_microfilm','texts','periodicals'
    } and not s.startswith(('ia-','fav-','booksbylanguage','additional_')))

def focus(kind,scores,queried):
    # Stable slices by collection and year. Rotate ordinary D61 recipes and
    # continuations separately, so changing feedback cannot displace either.
    if kind=='ranked':
        names=sorted((s for s in scores if scores[s]>0 and valid_series(s)
                      and s not in queried and s not in ('dticarchive','ericarchive')),
                     key=lambda s:(-scores[s],s))
        for i in range(0,len(names),16):
            yield 'ranked64',CONSTRAINT+'collection:('+' OR '.join(names[i:i+16])+')',1
        return
    groups={
        'eric':'collection:ericarchive',
        'dtic':'collection:dticarchive',
        'campus':'(subject:("College student newspapers" OR "Student newspapers" OR "College newspapers" OR "College catalogs" OR "Alumni magazines") OR title:("student newspaper" OR "college catalog" OR "university bulletin" OR "alumni magazine" OR "campus newspaper"))',
        'computing':'(collection:(computermagazines OR computermagazinesmisc OR computernewsletters OR videogamemagazines) OR subject:("Computer magazines" OR "Computer newsletters" OR "Internet directories" OR "Web sites" OR "Electronic publishing"))',
    }
    for year in range(2001,1995,-1):
        q=CONSTRAINT+f'year:{year} AND '+groups[kind]
        if kind in ('eric','dtic'):
            yield kind+str(year)+'-web',q+' AND (title:("online" OR "internet" OR "web" OR "resources" OR "digital" OR "electronic" OR "information technology" OR "network" OR "communications") OR subject:("Internet" OR "Web sites" OR "World Wide Web" OR "Information sources"))',1
        yield kind+str(year),q,1

def next_page(db,seed,scores,recover=False):
    rows=db.execute('select topic,url,found,state,at from searches order by id').fetchall()
    tried=set();follow=[];fail=Counter()
    queried=set()
    for topic,link,found,state,at in rows:
        if state=='ok':
            tried.add(link)
            q,p=parse(link)
            if topic in ('returns','ranked64') and q.startswith(CONSTRAINT+'collection:('):
                queried.update(q[len(CONSTRAINT+'collection:('):-1].split(' OR '))
            if found>p*2500 and p<1000:follow.append((topic,q,p+1))
        else:
            fail[link]+=1
            if at>now()-min(86400,900*2**min(7,fail[link]-1)):tried.add(link)
    def fresh(options):
        for topic,q,p in options:
            link=url(q,p)
            if link not in tried:return topic,link
    slot=('eric','computing','follow','dtic','ranked','base','campus','follow')[len(rows)%8]
    if not recover and slot not in ('base','follow'):
        choice=fresh(focus(slot,scores,queried))
        if choice:return choice
    base=fresh(row for row in recipes(seed,scores) if row[0]!='returns')
    # On every second continuation slot give new pages priority over retryable
    # errors such as the recorded bulletin01_p3 page 5 HTTP 507.
    parents={}
    for link,added,received in db.execute("select url,added,received from searches where state='ok' order by id"):
        q,p=parse(link)
        parents[url(q,p)]=(added or 0,received or 0,0)
    for failed,count in fail.items():
        if failed not in parents:parents[failed]=(0,0,count)
    pairs={(url(q,p-1),url(q,p)):(topic,q,p) for topic,q,p in follow}
    follow=[pairs[key] for key in follow_order(pairs,parents)]
    if recover:
        # Only promote an untried continuation. Low-yield pages stay eligible
        # in the ordinary rotation. Retry deadlines remain in force.
        for topic,q,p in follow:
            link=url(q,p)
            new,total,_=parents[url(q,p-1)]
            if link not in tried and not fail[link] and new>=100 and total and 5*new>=total:
                return topic,link
        return None
    continuation=fresh(follow)
    regular=(continuation or base) if slot=='follow' else (base or continuation)
    return regular or fresh(row for kind in ('eric','computing','dtic','ranked','campus')
                            for row in focus(kind,scores,queried))
"""Order public archive editions by observed reference yield. No eligibility changes."""
import re

GUIDE74 = re.compile(r'\b(?:manual|guidebook|handbook|catalogue|catalog|guide)\b', re.I)
GUIDE_TOPICS74 = (
    ('guide', 'title:(guide OR guidebook OR handbook OR catalog OR catalogue OR manual)'),
    ('services', 'title:("resource directory" OR "referral directory" OR "community resources" OR "services directory" OR "study abroad" OR "service providers" OR "summer programs" OR "community services")'),
    ('members', 'title:("exhibitor directory" OR "membership directory" OR "buyers guide" OR "business directory" OR "chamber of commerce" OR "visitor guide" OR "supplier directory" OR "festival program")'),
)


def guide_title(title):
    return isinstance(title, str) and bool(GUIDE74.search(title))


def guide_order(rows, docs):
    """Stable partition after ordinary scoring. Carry the unchanged original doc index."""
    return sorted(rows, key=lambda row: not guide_title(docs[row[3]].get('title')))


def guide_page(history, tried, make_url):
    """One targeted search after three other successes, never a burst after a failure."""
    count = 0
    for name, _, state, *_ in reversed(history):
        if (name or '').startswith('guide74-'):
            break
        if state == 'ok':
            count += 1
            if count == 3:
                break
    if count < 3:
        return None
    for year in (2000, 2001, 1999, 1998, 1997, 1996):
        for name, term in GUIDE_TOPICS74:
            query = f'year:{year} AND {term}'
            link = make_url(query)
            if link not in tried:
                return f'guide74-{name}{year}', link
    return None


def candidates(raw,link,reserved,scores,diagnostics=None):
    q,p=parse(link)
    doc=json.loads(raw)['response'];docs=doc['docs']
    need(doc['start']==(p-1)*2500 and len(docs)<=2500 and type(doc['numFound'])is int,'unexpected page')
    proof=dict(url=link,sha256=sha(raw),count=len(docs))
    reserved_count=0
    rows=[]
    for k,z,m in expand([(raw,proof)],set()):
        d=docs[m['doc_index']];title=d.get('title');date=m['date'];y=m['year']
        if not isinstance(title,str) or not title.strip() or not isinstance(date,str) or len(date)>128:continue
        if not re.fullmatch('[a-z0-9_][a-z0-9_.-]{0,200}',z) or not re.match('[0-9]{4}-[0-9]{2}-[0-9]{2}',date):continue
        if 'DjVuTXT' not in d.get('format',[]) or not isinstance(d.get('collection',[]),list) or 'sim_microfilm' in d.get('collection',[]):continue
        if str(d.get('access-restricted-item',False)).lower()not in ('false','0','none'):continue
        try:
            if not publication_year(date)==y==int(d['year'])==datetime.date.fromisoformat(date[:10]).year:continue
        except (KeyError,TypeError,ValueError):continue
        if date_warnings(k,y,title,''):continue
        alias=tag((z,date[:10],' '.join(title.casefold().split())))
        if tag(k.casefold())in reserved or alias in reserved:
            reserved_count+=1
            continue
        rows.append((k,z,proof['sha256'],m['doc_index'],y,date,alias))
    rows.sort(key=lambda r:(-scores.get(r[1],0),-r[4],tag(r[0])))
    if diagnostics is not None:
        diagnostics.update(reserved=reserved_count,other_exclusions=len(docs)-len(rows)-reserved_count)
    return rows,len(docs),doc['numFound']
def reserve(seed):
    data=(P/'reserved.gz').read_bytes()
    need(sha(data)==seed['hash'],'reservation hash')
    raw=gzip.decompress(data)
    need(len(raw)%16==0,'reservation size')
    return {raw[i:i+16]for i in range(0,len(raw),16)}
def route(db,n):
    # No additional search while any previously accepted row is unassigned.
    # shelf64 keeps at most one page of compact locators, never an OCR body.
    rows=db.execute(f'SELECT seq,{COLS} FROM shelf64 ORDER BY seq LIMIT 2501').fetchall()
    need(len(rows)<=2500,'unassigned overflow')
    want,_=pulse(db)
    cap=max(0,4800-n)
    count=min(len(rows),cap+want)
    share=4 if n<2500 else 2
    win=min(want,max(count-cap,count//share))
    cloud=count-win
    if count:
        db.execute('DELETE FROM shelf64 WHERE seq<=?',(rows[count-1][0],))
        # Interleave both destinations within the yield-sorted page.
        targets={'win64':[],'editions':[]}
        for j,row in enumerate(rows[:count]):
            dest='win64' if (j+1)*win//count>j*win//count else 'editions'
            targets[dest].append(row[1:])
        for table,batch in targets.items():
            changes=db.total_changes
            db.executemany(f'INSERT INTO {table}({COLS}) VALUES(?,?,?,?,?,?,?)',batch)
            need(db.total_changes-changes==len(batch),'route conflict')
    return dict(added=cloud,windows=win,deferred=len(rows)-count)

"""Secondary search queue. Never issue HTTP outside the existing source61 gate."""
# Calibrated using Windows receipt counts on 2026-12-16. These collections
# have hundreds of attempts, <.01 net EED/attempt and zero literal URL editions.
THIN106=frozenset(('greekgovernmentgazette','legislaturesofindia','vonter_stacks'))
def sample106(rows,docs,live):
    out=[]
    seen=Counter()
    for row in rows:
        k=row[1]
        if k in THIN106 and (live.get(k) or {}).get('urls',0)<2 and not guide_title(docs[row[3]].get('title')):
            seen[k]+=1
            if seen[k]>2:continue
        out.append(row)
    return out

def proposed106(rows,tried):
    # Use at most one in three existing turns. No increase in requests per tick.
    if len(rows)<2 or any(r[2]!='ok' or (r[0] or '').startswith('returns106-') for r in rows[-2:]):return
    families=[
        ('trade','collection:("chemistanddruggist" OR "writingmagazinesmisc" OR "boatanchors" OR "dlarc-newsletters")'),
        ('alumni','(title:("alumni magazine" OR "alumni news" OR "alumni bulletin" OR "alumni review" OR "alumni journal" OR "alumni quarterly" OR "campus newspaper" OR "student newspaper") OR subject:("Student newspapers and periodicals" OR "Alumni and alumnae"))'),
        ('research','collection:("nasa_ntrs_archive" OR "peel_newspapers" OR "b33055245")'),
        ('lists','(title:("membership roster" OR "supplier directory" OR "industry directory" OR "buyers directory" OR "product directory" OR "association directory" OR "exhibitor list" OR "conference handbook" OR "conference program" OR "internet yellow pages") OR subject:("Internet addresses" OR "Internet guides"))'),
        ('network','(title:("user group" OR "computer club" OR "digital libraries" OR "network administrators" OR "web resources" OR "online information" OR "shareware" OR "electronic publishing") OR subject:("World Wide Web directories" OR "Internet periodicals"))'),
        ('teaching','collection:("eric-microfiche" OR "ericarchive") AND (title:(Internet OR Online OR Web OR Websites OR Directory OR Resources) OR subject:("World Wide Web" OR "Internet" OR "Electronic Libraries"))')]
    for y in range(2001,1995,-1):
        for family,expr in families:
            query=CONSTRAINT+'year:'+str(y)+' AND '+expr
            link=url(query,1)
            if link not in tried:return 'returns106-'+family+str(y),link

def publish(db,i,link,raw,start,seed,scores,n=0):
    stats={}
    rows,received,found=candidates(raw,link,reserve(seed),scores,stats)
    topic=db.execute('select topic from searches where id=?',(i,)).fetchone()
    if topic and (topic[0] or '').startswith('wide71-'):
        rows=interleave_series(rows)
    docs=json.loads(raw)['response']['docs']
    if topic and (topic[0] or '').startswith(('guide74-','yield75-','program76-')):
        rows=interleave_series(rows)
    rows=prioritize76(guide_order(rows,docs),docs)
    previous=stored(db,'recent',{})
    live=previous.get('data',{}) if 0<=now()-previous.get('at',0)<86400 else {}
    selected=sample106(rows,docs,live)
    stats['deferred106']=len(rows)-len(selected)
    stats['other_exclusions']+=stats['deferred106']
    rows=selected
    if topic and (topic[0] or '').startswith(('returns106-','gain112-')):
        rows=interleave_series(rows)
    with db:
        if not db.in_transaction:db.execute('BEGIN IMMEDIATE')
        need(not db.execute('SELECT 1 FROM shelf64 LIMIT 1').fetchone(),'unassigned rows')
        changes=db.total_changes
        db.executemany(f'INSERT INTO shelf64({COLS}) VALUES(?,?,?,?,?,?,?) ON CONFLICT DO NOTHING',rows)
        added=db.total_changes-changes
        distribution=Counter(r[0] for r in db.execute('select series from shelf64'))
        hits=sum(guide_title(docs[j]['title']) for j, in db.execute('select doc_index from shelf64'))
        stats.update(series=len(distribution),top=distribution.most_common(3),guide_hits=hits)
        result=route(db,n)
        need(added==sum(result.values()),'routing totals')
        changed=db.execute('UPDATE searches SET state=?,sha=?,found=?,received=?,added=?,elapsed=? WHERE id=? AND url=?',
            ('ok',sha(raw),found,received,added,round(time.monotonic()-start,3),i,link))
        need(changed.rowcount==1,'missing receipt')
        stats.update(id=i,accepted=added,received=received,duplicates=len(rows)-added)
        need(sum(stats[k] for k in ('reserved','other_exclusions','duplicates','accepted'))==received,'diagnostics mismatch')
        save(db,'diagnostics69',(stored(db,'diagnostics69',[])+[stats])[-64:])
    return dict(received=received,found=found,accepted=added,**result)

def request(db,topic,link,windows_only=False):
    import fcntl,requests,signal
    def expired(*_):raise TimeoutError()
    need(not (R/'lock').is_symlink(),'lock')
    with (R/'lock').open('a+b')as f:
        signal.signal(signal.SIGALRM,expired)
        signal.alarm(320)
        try:fcntl.flock(f,fcntl.LOCK_EX)
        except TimeoutError:return {'state':'busy'}
        finally:signal.alarm(0)
        if not allow():return {'state':'paused'}
        if not allow():return {'state':'paused'}
        if windows_only and not pulse(db)[0]:return {'state':'stocked'}
        start=time.monotonic()
        with db:
            i=db.execute('INSERT INTO searches(at,topic,url,state) VALUES(?,?,?,?)',(now(),topic,link,'started')).lastrowid
        try:
            with requests.Session()as client:
                client.trust_env=False
                signal.alarm(55)
                with client.get(link,stream=True,allow_redirects=False,timeout=(9,22),headers={'User-Agent':'PeriodicalHistory/1.0'})as r:
                    code=r.status_code
                    if code in (401,403,429,503):hold(code)
                    elif signal87(r.headers):
                        hold(code)
                        raise ValueError('provider wait')
                    if code!=200:raise ValueError('HTTP '+str(code))
                    raw=bytearray()
                    for chunk in r.iter_content(32768):
                        need(len(raw)+len(chunk)<=2*1024**2,'oversize')
                        raw.extend(chunk)
                    if soft87(raw):
                        hold('soft-throttle')
                        raise ValueError('service throttle page')
                    return (i,bytes(raw),start)
        except Exception as e:
            why=str(e) if type(e)is ValueError else type(e).__name__
            with db:db.execute('UPDATE searches SET state=?,elapsed=? WHERE id=?',(why,time.monotonic()-start,i))
            return dict(state='failed',topic=topic,reason=why)
        finally:
            signal.alarm(0)
YEARS69 = tuple(range(2001, 1995, -1))

def valid_hints(rows):
    if not isinstance(rows, list) or len(rows) > 16:
        return []
    out = []
    for row in rows:
        if not isinstance(row, list) or len(row) != 3:
            return []
        name, years, stock = row
        if (not isinstance(name, str) or not re.fullmatch('[a-z0-9][a-z0-9_-]{0,80}', name)
                or type(stock) is not int or stock < 0 or not isinstance(years, list)
                or len(years) != 6 or any(type(y) is not int for y in years)
                or set(years) != set(YEARS69)):
            return []
        out.append(row)
    return out if len({row[0] for row in out}) == len(out) else []


def source_choices(hints, live, available, probes):
    """Diverse refill order. Keep a miss local to its collection and year."""
    wanted = {}
    for rank,(name, years, stock) in enumerate(valid_hints(hints)):
        if stock < 30:
            wanted[name] = (1 / (1 + rank), years)
    for name, row in live.items():
        if (row.get('success', 0) >= 3 and row.get('urls', 0) >= 2
                and row.get('url_units', 0) > 0 and name not in wanted):
            value = row['url_units'] / (120 + row['seconds'])
            wanted[name] = (value / (value+150), YEARS69)
    history = Counter()
    for name, added in probes:
        history[name] += 1 if added else 2
    for name in sorted(wanted, key=lambda s: ((1 + history[s]) / wanted[s][0], s)):
        if available.get(name, 0) < 30:
            for year in wanted[name][1]:
                yield name, year

INITIAL69={'cursor': 59855, 'prior': 55229, 'hints': [['lunita_newspaper', [2000, 1999, 2001, 1996, 1998, 1997], 0], ['il-piccolo', [2000, 1999, 2001, 1997, 1998, 1996], 0], ['folkscanomy_miscellaneous', [1996, 1999, 1997, 1998, 2001, 2000], 0], ['eldiariopalentino', [2001, 2000, 1997, 1996, 1999, 1998], 0], ['megahertz-magazine', [2000, 1999, 1998, 1997, 1996, 2001], 0], ['nhml_london', [1996, 2001, 1998, 1997, 2000, 1999], 30], ['grafton9', [2000, 2001, 1999, 1998, 1996, 1997], 0], ['programming_books', [2000, 1998, 2001, 1999, 1997, 1996], 0], ['atari-newsletters', [2001, 2000, 1999, 1997, 1996, 1998], 18], ['sparrowsnestlibrary', [2000, 2001, 1999, 1998, 1997, 1996], 0], ['ny_botanical_garden', [1996, 2001, 1998, 1997, 2000, 1999], 0], ['financialaudits', [1997, 1996, 2000, 1998, 1999, 2001], 0], ['ambslibrary', [2001, 2000, 1999, 1997, 1996, 1998], 1], ['biodiversity', [1997, 1998, 2000, 2001, 1999, 1996], 173], ['lyons-family-association', [1998, 1997, 2001, 2000, 1999, 1996], 0], ['microfiche', [1997, 1998, 2001, 1999, 1996, 2000], 16]], 'at': 1797305500}
def hints69(db):
    # Reuse signed aggregate preferences, never a stale allocation request.
    saved=stored(db,'ranking69',INITIAL69)
    try:
        link=P/'win64.json'
        info=link.lstat()
        if (stat.S_ISREG(info.st_mode) and info.st_nlink==1 and info.st_uid==os.getuid()
                and stat.S_IMODE(info.st_mode)==0o600 and info.st_size<=8192):
            with link.open('rb') as f:
                need(os.path.samestat(info,os.fstat(f.fileno())),'heartbeat changed')
                msg=json.loads(f.read(8193))
            report=msg.get('discovery',{})
            at=msg['at']
            if (type(at) is int and 0<=now()-at<600 and type(report.get('cursor')) is int
                and type(report.get('prior')) is int and 4500<=report['cursor']-report['prior']<=8000
                and report['cursor']>=saved['cursor'] and at>saved['at'] and valid_hints(report['hints'])):
                saved=dict(at=at,cursor=report['cursor'],prior=report['prior'],hints=report['hints'])
                with db:save(db,'ranking69',saved)
    except (AttributeError,KeyError,TypeError,OSError,ValueError,RecursionError):
        pass
    if not 0<=now()-saved['at']<86400:return []
    return valid_hints(saved['hints'])

def stock69(db):
    # jobs contains previously leased and cooling editions too.
    with closing(connect(REG)) as reg:
        claimed={r[0].casefold() for r in reg.execute('select id from jobs')}
    return Counter(s for k,s in db.execute('select id,series from editions') if k.casefold() not in claimed)

"""Use conservative lower bounds on known material, never invent catalogue entries."""

def order_targets(candidates, historical, assigned):
    """Prefer genuine gaps across machines over a gap in a single worker.

    Historical and live counts may overlap. Use their maximum, not their sum.
    Keep partially covered years as fallbacks, preserving stable priority ties.
    """
    def key(item):
        name, year = item
        known = historical.get(name, (0,) * 6)[year - 1996]
        count = max(known, assigned.get(item, 0))
        return (count > 0, count >= 30, count)
    return sorted(candidates, key=key)


def follow_order(links, history):
    """Order continuation pages by the parent's new-edition fraction and retry history."""
    def key(pair):
        previous, current = pair
        added, seen, _ = history.get(previous, (0, 0, 0))
        failures = history.get(current, (0, 0, 0))[2]
        return (failures, -(added + 1) / (seen + 20))
    return sorted(links, key=key)

HISTORICAL69={'2600decssscans': [0, 2, 0, 1, 3, 0], '425-dx-news': [52, 52, 52, 51, 52, 53], '50mhz-dx-bulletin': [0, 0, 0, 12, 12, 12], '64dream-magazine': [0, 0, 8, 21, 3, 0], '64er_magazine': [11, 12, 12, 1, 0, 0], '64magazine': [0, 0, 8, 0, 0, 0], '73-magazine': [12, 12, 12, 6, 0, 0], 'a-one': [0, 0, 0, 0, 6, 52], 'aarl009-005': [0, 0, 5, 2, 5, 0], 'aarl023-002': [0, 0, 1, 0, 3, 2], 'abitare-a-roma': [18, 11, 10, 9, 10, 11], 'academiccatalogs': [0, 0, 0, 0, 1, 2], 'acca-journal': [0, 0, 2, 6, 3, 0], 'accu': [0, 0, 4, 0, 0, 0], 'acorn-news-service': [0, 0, 23, 24, 0, 23], 'acornuser': [14, 15, 16, 15, 13, 13], 'actionplusmagazine': [0, 0, 3, 9, 0, 5], 'actsandfacts': [0, 0, 0, 11, 0, 0], 'africaintermennonitemission': [0, 0, 1, 1, 0, 1], 'agnesscottcollege': [0, 0, 0, 1, 1, 2], 'agopublications': [0, 0, 1, 1, 1, 1], 'agspublications': [0, 0, 1, 3, 1, 3], 'air-niugini-inflight': [0, 0, 0, 6, 0, 0], 'akron-canton-pc-users-group': [0, 0, 0, 0, 11, 9], 'albany-ara': [0, 0, 3, 8, 0, 3], 'albanynewspapers': [50, 50, 35, 52, 51, 51], 'albertabluejay': [0, 0, 4, 4, 0, 3], 'albertagovernmentpublications': [3, 0, 15, 55, 290, 226], 'albertanativenews': [0, 0, 0, 5, 0, 8], 'allen_county': [0, 1, 6, 7, 4, 7], 'alternateroutes': [0, 0, 0, 1, 1, 1], 'amateur-computer-group-new-jersey': [0, 0, 10, 0, 10, 10], 'amazing-computing-magazine': [12, 12, 12, 8, 0, 0], 'ambslibrary': [1, 1, 3, 1, 1, 1], 'americancinematographer': [12, 12, 12, 11, 0, 1], 'americangirlmagazine': [0, 0, 0, 6, 0, 0], 'americanlegionhq': [0, 0, 12, 12, 12, 12], 'americanmuseumnaturalhistory': [0, 0, 0, 0, 0, 5], 'americannumismaticsociety': [0, 0, 0, 1, 1, 1], 'amiga-active': [0, 0, 0, 0, 5, 9], 'amiga-cd32-magazine': [3, 0, 0, 0, 0, 0], 'amiga-computing-magazine': [13, 10, 0, 0, 0, 0], 'amiga-mag-dutch': [6, 4, 0, 0, 0, 0], 'amigabooks': [5, 0, 1, 0, 0, 0], 'amigactive': [0, 0, 0, 3, 3, 0], 'amigafever': [0, 0, 1, 3, 0, 0], 'amigagamesgerman': [3, 0, 0, 0, 0, 0], 'amigainformer': [3, 6, 5, 1, 0, 0], 'amigajokergerman': [8, 0, 0, 0, 0, 0], 'amigamagazin': [8, 1, 0, 0, 0, 0], 'amigamagazineitalian': [11, 11, 0, 0, 0, 0], 'amigashopper': [25, 3, 0, 0, 0, 0], 'amigauserinternational': [7, 1, 0, 0, 0, 0], 'amsat-newsletter': [0, 0, 0, 7, 7, 6], 'anchorage-amateur-radio-club': [12, 12, 12, 11, 12, 12], 'andrusslibrary': [5, 5, 5, 4, 5, 4], 'ann-arbor-observer': [14, 14, 14, 13, 13, 13], 'annual-reports-archive': [0, 0, 2, 2, 3, 4], 'antarctic-bulletin': [0, 0, 0, 5, 38, 0], 'apc-': [0, 0, 11, 3, 0, 0], 'apc199': [0, 0, 0, 10, 0, 0], 'apc200': [0, 0, 0, 0, 12, 12], 'aphmigel': [0, 3, 1, 2, 2, 4], 'apple-newsletters': [0, 1, 1, 10, 11, 8], 'apple-users-society-of-melbourne': [0, 0, 0, 0, 11, 11], 'applemagazines': [14, 6, 4, 2, 1, 1], 'applemedia': [1, 1, 0, 0, 1, 1], 'arcademanuals': [0, 0, 0, 0, 5, 0], 'archbishopwilliamshighschoolyearbooks': [0, 0, 1, 1, 0, 1], 'architectureboston': [0, 0, 1, 1, 0, 1], 'arnewsline': [5, 47, 17, 0, 0, 15], 'artmagazines_misc': [0, 0, 0, 3, 0, 0], 'arxiv': [0, 0, 1, 0, 3, 6], 'ashevillebuncombetech': [1, 0, 1, 1, 1, 1], 'ashml-annual-reports': [0, 0, 1, 1, 1, 1], 'asianamericancivicassociation': [0, 0, 0, 22, 23, 23], 'aspe-archives': [0, 0, 0, 1, 1, 1], 'assumptioncollegelibrary': [0, 0, 1, 1, 1, 1], 'astoriana': [0, 0, 0, 2, 1, 0], 'astoriaregatta': [0, 0, 0, 0, 1, 2], 'asua': [0, 0, 0, 2, 0, 2], 'atari-newsletters': [32, 23, 41, 8, 2, 0], 'atco-newsletter': [4, 4, 4, 4, 4, 4], 'auburnulibrary': [0, 0, 0, 0, 1, 3], 'audiomagazinesmisc': [27, 14, 13, 11, 0, 1], 'augustastateuniversity-reese': [0, 0, 0, 0, 2, 1], 'auraria': [0, 0, 0, 0, 5, 4], 'australian-anarchist-zine-archive': [0, 0, 0, 0, 3, 2], 'australian-statistics': [0, 0, 4, 3, 62, 91], 'auugnewsletter': [5, 4, 5, 0, 0, 1], 'avila-university-alumni': [0, 0, 1, 1, 0, 3], 'avila-university-newspapers': [0, 0, 0, 9, 9, 6], 'avilauniversity': [0, 0, 0, 1, 1, 1], 'ballarat-amateur-radio': [0, 0, 8, 3, 3, 3], 'baptist-heritage-library': [0, 0, 1, 1, 2, 3], 'bar-hill-news': [0, 0, 0, 11, 1, 11], 'barnardcollege': [0, 0, 4, 4, 4, 3], 'bayareareporter': [52, 52, 53, 49, 49, 52], 'bbs-magazine': [3, 0, 0, 0, 0, 0], 'bbsmagazine': [4, 0, 0, 0, 0, 0], 'bc_govpubs': [0, 0, 0, 0, 83, 50], 'beijing-review': [0, 0, 0, 1, 1, 1], 'belgianlacesnewsletter': [0, 0, 0, 4, 0, 0], 'bellinghampubliclibrary': [0, 0, 2, 2, 0, 3], 'berkleypubliclibrary': [0, 0, 2, 2, 0, 2], 'bernalpapers': [0, 0, 0, 3, 6, 0], 'bhlexpandingaccess': [1, 1, 1, 1, 1, 0], 'bibliographical-society-canada': [0, 0, 1, 1, 0, 2], 'bichler-nitzan-archives': [9, 6, 4, 2, 3, 8], 'bicycle-hams': [0, 0, 4, 4, 2, 3], 'bigelowfreepubliclibrary': [0, 0, 1, 1, 1, 1], 'biodiversity': [49, 39, 40, 44, 48, 44], 'biostor': [0, 1, 2, 1, 7, 8], 'birminghamsouthern': [0, 0, 0, 1, 3, 1], 'bit_rivista': [11, 4, 0, 0, 0, 0], 'bitsavers_apple': [9, 0, 0, 0, 0, 0], 'bitsavers_dec': [2, 3, 0, 0, 0, 0], 'bitsavers_hp': [16, 11, 1, 0, 0, 0], 'bitsavers_ibm': [4, 5, 2, 3, 0, 0], 'bitsavers_microsoft': [1, 0, 1, 7, 0, 0], 'bitsavers_ti': [0, 4, 1, 3, 0, 0], 'bitsavers_unsorted': [21, 38, 6, 12, 0, 0], 'bitsavers_xerox': [5, 0, 0, 0, 0, 0], 'blacklisted411': [1, 0, 3, 0, 0, 0], 'blmlibrary': [2, 0, 5, 2, 5, 5], 'boardwatch-': [8, 13, 8, 0, 0, 0], 'boatingmagazines': [0, 0, 0, 3, 0, 0], 'bollettino-parocchiale': [2, 2, 3, 1, 1, 1], 'bookclubofcalifornia': [0, 0, 0, 1, 1, 1], 'booksbylanguage_arabic': [3, 1, 1, 3, 1, 1], 'booksbylanguage_french': [0, 0, 0, 1, 1, 3], 'booksbylanguage_german': [8, 9, 0, 1, 3, 5], 'booksbylanguage_hungarian': [1, 2, 1, 4, 1, 0], 'booksbylanguage_italian': [0, 0, 3, 0, 1, 0], 'booksbylanguage_japanese': [5, 1, 4, 2, 3, 2], 'booksbylanguage_lithuanian': [0, 3, 0, 0, 0, 0], 'booksbylanguage_polish': [0, 0, 0, 0, 3, 0], 'booksbylanguage_portuguese': [2, 2, 0, 0, 1, 1], 'booksbylanguage_romanian': [4, 2, 3, 0, 0, 0], 'booksbylanguage_russian': [1, 0, 1, 2, 1, 1], 'booksbylanguage_spanish': [3, 5, 3, 7, 5, 4], 'booksbylanguage_swedish': [0, 0, 1, 2, 0, 0], 'boot-magazine': [4, 3, 4, 0, 0, 0], 'boralaskin_casebooks': [2, 3, 2, 3, 2, 5], 'bostoninformer': [0, 0, 1, 1, 0, 3], 'bostonlatinschool': [0, 0, 1, 3, 2, 3], 'bostonsocietyofarchitectschapterletter': [0, 0, 5, 2, 0, 3], 'bowdoincollege': [4, 3, 4, 3, 4, 4], 'bplgovdocs': [2, 1, 2, 2, 6, 6], 'bplill': [0, 0, 1, 1, 1, 1], 'brethrenhistoricallibraryandarchives': [0, 0, 1, 1, 1, 0], 'bristol-record-society-collection': [0, 0, 0, 0, 1, 2], 'british-amstrad-pcw-club': [0, 0, 5, 1, 0, 0], 'britishtelecommunications': [5, 5, 5, 5, 0, 0], 'brooksfreelibrary': [0, 0, 2, 2, 1, 2], 'browardcollege': [0, 0, 2, 2, 2, 3], 'brynmawrcollege': [0, 0, 2, 1, 1, 0], 'bulge-bugle': [0, 0, 0, 4, 0, 0], 'bulletin-f8ref': [0, 0, 0, 0, 0, 15], 'bulletin-urc': [0, 0, 0, 0, 0, 24], 'businessmagazines_misc': [0, 0, 0, 16, 1, 0], 'butleruniversity': [0, 0, 1, 1, 1, 1], 'byte-magazine': [13, 27, 9, 0, 0, 0], 'byucampuspublications': [0, 0, 0, 0, 1, 2], 'byuspecialcollections': [0, 0, 0, 4, 0, 0], 'byustudentnewspapers': [0, 0, 77, 188, 186, 185], 'cabarruscollege': [0, 0, 1, 1, 1, 0], 'cabhc_newspapers': [0, 0, 0, 12, 11, 12], 'cal-poly-amateur-radio': [0, 0, 2, 1, 0, 0], 'california-historical-radio-society-journal': [0, 0, 2, 1, 2, 1], 'californiahumanitiescollection': [0, 0, 4, 4, 4, 3], 'callbook': [0, 2, 0, 1, 1, 1], 'cambridgerindgeandlatinschoolyearbooks': [0, 0, 1, 1, 0, 1], 'canadahongkonglibrary': [0, 0, 4, 4, 0, 3], 'canadianagriculturallibrary': [1, 1, 2, 2, 1, 2], 'canadiantheses': [1, 3, 2, 8, 8, 6], 'capital-apple-mac-performa-user-group': [0, 0, 0, 0, 2, 5], 'capital-pc-user-group': [3, 10, 9, 0, 0, 0], 'caribiana': [0, 0, 2, 2, 0, 2], 'carletonarchives': [0, 0, 0, 7, 8, 6], 'carolina-dx-association': [0, 0, 0, 0, 0, 3], 'carroll-archive': [1, 2, 0, 0, 1, 1], 'cars-newsletter': [0, 11, 12, 12, 0, 7], 'carverpubliclibrary': [0, 0, 1, 1, 0, 1], 'catalogs_inbox': [4, 1, 0, 8, 13, 11], 'cautbulletin': [10, 10, 10, 10, 10, 10], 'cdinteractief': [11, 10, 0, 0, 0, 0], 'cdl': [0, 1, 1, 1, 4, 3], 'cdromsoftware': [2, 0, 1, 0, 0, 1], 'centenarycollegeoflouisiana': [0, 0, 4, 5, 5, 8], 'chelmsfordpubliclibrary': [0, 0, 1, 1, 1, 1], 'chicago-bear-report': [0, 0, 0, 3, 0, 0], 'chipmagazine': [5, 16, 11, 2, 10, 10], 'chowan': [0, 0, 1, 0, 1, 1], 'christiancourier': [45, 44, 44, 26, 24, 0], 'cia-collection': [0, 0, 0, 2, 6, 0], 'ciareadingroom': [0, 0, 13, 0, 0, 6], 'cincinnati-commodore-computer-club': [2, 5, 1, 4, 13, 2], 'cinefantastiquemag': [0, 0, 0, 3, 0, 0], 'cinemamagazinesmisc': [0, 1, 1, 8, 0, 0], 'citizensproject': [0, 1, 6, 9, 1, 1], 'ckut-radio': [0, 0, 0, 2, 3, 1], 'claimsmemoirs': [0, 0, 0, 1, 2, 0], 'claremontschooloftheology': [1, 0, 0, 1, 1, 2], 'clarioncall-1923': [1, 1, 1, 1, 1, 0], 'clarionuniversitylibraries': [0, 0, 0, 1, 2, 2], 'classicgamermagazine': [0, 0, 0, 2, 3, 2], 'clemson': [0, 0, 3, 2, 1, 1], 'cleveland-area-ti-99-4a-users-groups': [0, 0, 4, 0, 1, 0], 'clevelandmuseumofartpressreleases': [0, 1, 0, 13, 2, 9], 'club-nintendo-magazine': [0, 3, 8, 0, 0, 0], 'cma-members-magazine': [0, 0, 10, 9, 0, 7], 'cmj': [1, 0, 3, 4, 2, 0], 'cms-history': [0, 0, 0, 0, 0, 8], 'cms-pubs': [0, 0, 2, 1, 0, 4], 'cms-reports': [1, 0, 1, 1, 4, 2], 'cms-ssa': [1, 4, 1, 4, 0, 0], 'cms-trustee': [0, 0, 1, 1, 0, 1], 'coastal-area-users-group': [0, 0, 0, 0, 6, 5], 'coastalcarolinacommunitycollege': [0, 0, 0, 1, 1, 1], 'coincascadeltd': [0, 0, 8, 0, 0, 0], 'coldfusion_developers_journal': [0, 0, 0, 6, 12, 12], 'college-football-media-guides': [0, 0, 0, 4, 14, 7], 'college-football-preview': [0, 0, 0, 13, 0, 2], 'collegemagazines': [0, 0, 1, 11, 0, 1], 'collegeofthealbemarle': [0, 0, 1, 3, 1, 2], 'collegeofwilliamandmary': [0, 0, 0, 0, 2, 2], 'collegeradio-charts': [0, 1, 0, 1, 1, 2], 'collegeradio-dj-playlists': [9, 19, 8, 6, 4, 4], 'collegesportsmediaguides': [0, 0, 1, 7, 6, 4], 'colorado-senior-network-user-group': [0, 0, 0, 0, 12, 12], 'coloradocollege': [0, 0, 1, 1, 1, 1], 'columbialongmhl': [0, 0, 2, 1, 1, 0], 'columbiatheologicalseminary': [0, 0, 2, 1, 1, 3], 'columbiauniversitylibraries': [0, 0, 1, 1, 2, 2], 'columbus-computer-society': [0, 0, 0, 7, 11, 8], 'comics_inbox': [8, 6, 5, 12, 4, 7], 'commodore-computer-users-group-queensland': [9, 4, 0, 0, 0, 0], 'commodore-mail-link-newsletter': [0, 0, 6, 1, 0, 0], 'commodore-newsletters': [0, 5, 9, 1, 0, 0], 'commodoreamigamanuals': [4, 7, 2, 3, 1, 0], 'commodoremagazines': [20, 21, 15, 16, 8, 7], 'communitymediareview': [0, 0, 0, 0, 4, 4], 'compileclub-magazine-jp': [0, 0, 8, 1, 0, 0], 'computer-arts': [1, 1, 2, 1, 1, 0], 'computer-shopper-': [2, 5, 2, 2, 1, 0], 'computer-shopper-2000s': [0, 0, 0, 0, 2, 1], 'computer-user-magazine-greek': [3, 11, 7, 0, 0, 0], 'computercatalogs': [4, 3, 0, 0, 0, 2], 'computergamereview': [6, 0, 0, 0, 0, 0], 'computergamesstrategyplus': [3, 13, 14, 9, 6, 3], 'computergamingworld': [13, 12, 12, 12, 12, 12], 'computermagazinesfrench': [41, 37, 24, 14, 4, 18], 'computermagazinesspanish': [10, 22, 11, 8, 0, 4], 'computermanuals': [1, 3, 0, 1, 0, 1], 'computernewsletters-misc': [8, 4, 10, 3, 10, 10], 'computerpress': [6, 0, 0, 0, 0, 0], 'computershopper_': [0, 0, 0, 0, 0, 6], 'computerstudio': [12, 10, 12, 12, 12, 6], 'computerworld': [124, 130, 118, 107, 94, 58], 'concordia-archives-private-fonds': [0, 0, 0, 1, 8, 0], 'concordiauniversitychicago': [0, 0, 4, 3, 0, 1], 'conferencereport': [0, 0, 1, 1, 0, 2], 'connecticutstatelibrary': [0, 0, 1, 1, 0, 1], 'consolemania': [0, 0, 5, 1, 0, 0], 'consolemanuals_unsorted': [9, 8, 0, 0, 0, 6], 'consumerelectronicscatalogs': [0, 1, 2, 5, 1, 1], 'contest_gazette': [0, 0, 0, 0, 0, 3], 'copiahlincolncommunitycollege': [0, 0, 1, 2, 0, 2], 'cornhusker-collection': [0, 0, 0, 15, 5, 9], 'courier': [0, 1, 1, 1, 1, 1], 'cpugossermagazine': [1, 0, 2, 1, 0, 0], 'crackedmagazine': [0, 0, 0, 10, 0, 0], 'crawfordcountyavalanche-collection': [12, 12, 12, 12, 12, 12], 'creationmatters': [0, 0, 0, 6, 0, 0], 'creationresearchsocietyq': [0, 0, 0, 4, 0, 0], 'cro-hacker': [0, 0, 5, 1, 0, 0], 'crrslibrary': [0, 0, 1, 1, 0, 1], 'cspridecenter': [1, 0, 7, 13, 6, 3], 'cuamiga-magazine': [12, 12, 10, 0, 0, 0], 'cugs-archive': [3, 0, 0, 0, 0, 0], 'cvg-magazine': [12, 12, 12, 11, 0, 1], 'dallas-oracle-users-group': [0, 0, 5, 0, 0, 0], 'danbury-area-computer-society': [0, 0, 11, 0, 0, 0], 'danspapers': [46, 46, 48, 48, 51, 46], 'darc-dxnl': [0, 0, 12, 1, 0, 0], 'data-general-users-group': [0, 0, 5, 0, 0, 0], 'david-l-mills': [0, 2, 1, 1, 0, 0], 'davidsoncollege': [0, 0, 0, 1, 1, 1], 'deddington-news': [0, 0, 0, 10, 10, 10], 'defense-dept': [15, 37, 14, 16, 24, 0], 'democraticleft': [0, 0, 0, 4, 0, 0], 'dengekiplaystation': [0, 0, 0, 0, 1, 3], 'derive_user_group_newsletter': [4, 4, 4, 4, 4, 4], 'diablo-valley-pc-users-group': [0, 0, 4, 0, 0, 0], 'diario_cronica_buenos_aires': [0, 0, 0, 0, 35, 0], 'dicasandtrquesparaplaystation': [0, 0, 0, 0, 0, 11], 'digitallibraryindia': [28, 1, 36, 45, 16, 10], 'digitalpressmagazine': [4, 3, 4, 4, 2, 3], 'digitaltransportation_documents': [0, 0, 2, 26, 19, 29], 'diplomacyzines': [34, 38, 25, 7, 15, 13], 'disneyadventures': [0, 0, 0, 3, 0, 0], 'dkuug-nyt': [0, 0, 5, 0, 0, 0], 'dlarc-catalogs': [6, 7, 5, 6, 4, 5], 'dlarc-fcc': [1, 1, 0, 0, 2, 4], 'dlarc-magazines': [1, 1, 0, 7, 2, 2], 'dlarc-newsletters': [12, 1, 0, 8, 15, 10], 'dlarc-newsletters-misc': [0, 4, 3, 1, 4, 8], 'dlarc-technicalpapers': [1, 1, 0, 0, 0, 1], 'doi-reports-dept-of-interior': [0, 0, 5, 7, 4, 4], 'dominicanuniversityriverforestillinois': [0, 0, 1, 1, 1, 1], 'don_lancaster': [4, 5, 2, 5, 3, 0], 'dpk_magazine': [0, 0, 0, 0, 9, 9], 'dreamcast-mag-paragon': [0, 0, 0, 7, 18, 14], 'dreamcastmagazine': [0, 0, 0, 9, 16, 5], 'dreamcastmonthly': [0, 0, 0, 4, 12, 1], 'drew-acorn': [22, 16, 2, 3, 4, 5], 'drew-university-methodist-library': [0, 0, 4, 3, 0, 1], 'dticarchive': [225, 224, 334, 294, 404, 2691], 'durham-personal-computer-users-club': [0, 0, 0, 3, 5, 1], 'dx-hotline': [0, 0, 10, 6, 0, 12], 'dx-listening-digest': [0, 0, 0, 0, 0, 35], 'ealnewsletter': [0, 0, 0, 0, 1, 2], 'eastbridgewaterlibrary': [0, 0, 1, 1, 1, 1], 'eastern-iowa-dx': [0, 0, 3, 4, 4, 4], 'eastonhistoricalsociety': [0, 0, 1, 1, 1, 1], 'edmonton-independent-news': [0, 0, 0, 0, 52, 1], 'egm2magazine': [0, 1, 3, 0, 0, 0], 'el_adelantado_de_segovia': [60, 0, 0, 0, 0, 0], 'elcajon-arc': [0, 0, 0, 0, 0, 3], 'eldiariopalentino': [0, 0, 361, 356, 0, 0], 'electronic-gaming-monthly': [1, 2, 3, 6, 1, 17], 'electronique_et_loisirs': [0, 0, 0, 7, 12, 12], 'elettronica2000': [11, 2, 2, 3, 0, 1], 'elizabethtowncollege': [0, 0, 1, 1, 1, 1], 'elonuniversity': [0, 0, 0, 2, 1, 2], 'emerging-infectious-diseases': [0, 0, 0, 5, 0, 0], 'encounters-film-festival': [0, 0, 0, 1, 2, 2], 'enigmaamigarun': [9, 3, 8, 6, 10, 4], 'entertainmentweeklymagazine': [0, 0, 0, 8, 1, 0], 'epsam_yearbooks': [0, 0, 0, 0, 0, 14], 'eric-microfiche': [183, 204, 182, 353, 281, 494], 'ericarchive': [59, 164, 306, 879, 2451, 4131], 'erindalianmedium': [20, 25, 20, 22, 24, 22], 'esquiremagazine': [0, 0, 0, 12, 0, 0], 'etsi_standards': [0, 1, 0, 3, 3, 49], 'eugene-pcjr-club': [0, 0, 7, 4, 4, 2], 'europeanlibraries': [4, 12, 3, 5, 4, 4], 'evergreen-college': [21, 0, 0, 0, 0, 0], 'experimental-television-center': [0, 0, 1, 4, 5, 2], 'exponentiibrighamyounguniv': [0, 0, 0, 1, 1, 1], 'facultyeventprogrammes': [4, 1, 2, 0, 10, 16], 'falmouthpubliclibrary': [0, 0, 1, 1, 0, 1], 'famitsu-dreamcast-mag': [0, 0, 0, 1, 3, 3], 'fayettevillestate': [0, 0, 1, 1, 3, 1], 'fbis-reports-east-asia': [18, 0, 0, 1, 0, 0], 'fcc-daily-digest': [0, 0, 0, 1, 1, 1], 'fcc-ecfs': [3, 2, 11, 1, 0, 7], 'fdlpec': [7, 3, 5, 4, 7, 3], 'fec-record-newsletter': [0, 0, 0, 13, 1, 0], 'field-technical-manuals': [0, 0, 0, 3, 2, 4], 'fieldmuseumlibrary-texts': [1, 0, 0, 0, 6, 0], 'fieldnotesclir2016': [1, 1, 2, 1, 1, 0], 'film-magazine-polish': [11, 12, 0, 0, 0, 4], 'filmscoremonthly': [10, 9, 10, 10, 9, 10], 'financialaudits': [0, 0, 17, 21, 5, 27], 'fishercollege': [0, 0, 0, 1, 1, 2], 'fists-club': [0, 0, 10, 4, 2, 6], 'fitchburgstateuniversity': [0, 0, 0, 20, 17, 21], 'flashbackcollection': [0, 0, 0, 4, 0, 0], 'flintpubliclibrary': [0, 0, 1, 1, 1, 2], 'florida-macintosh-users-group': [0, 0, 0, 0, 0, 3], 'floridainternationaluniversity': [0, 0, 1, 1, 2, 2], 'folkscanomy_academic': [0, 0, 0, 3, 1, 3], 'folkscanomy_computer_inbox': [11, 22, 11, 12, 13, 9], 'folkscanomy_defense': [0, 0, 0, 4, 4, 2], 'folkscanomy_games': [0, 0, 2, 2, 2, 3], 'folkscanomy_military': [0, 0, 0, 2, 1, 0], 'folkscanomy_miscellaneous': [103, 141, 145, 121, 281, 152], 'folkscanomy_philosophy': [8, 23, 70, 163, 498, 76], 'folkscanomy_politics': [0, 0, 1, 0, 0, 2], 'folkscanomy_prepper': [0, 0, 0, 2, 2, 1], 'folkscanomy_religion_bible': [0, 0, 1, 0, 2, 1], 'folkscanomy_sheetmusic': [0, 0, 0, 1, 1, 1], 'fortmasonnewsletters': [0, 0, 5, 4, 8, 6], 'fortwayneradioclub': [0, 0, 0, 0, 0, 7], 'framinghamstateuniversity': [0, 0, 1, 1, 0, 1], 'francisacountwaylibrary': [9, 5, 5, 7, 3, 2], 'fresno-commodore-user-group': [0, 0, 4, 0, 0, 0], 'frickartresearchlibrary': [0, 0, 0, 0, 0, 3], 'fringe': [28, 21, 43, 45, 235, 138], 'friuli-nel-mondo': [12, 9, 12, 12, 12, 0], 'fsawordsandvision': [0, 0, 0, 4, 0, 0], 'fswlibraries': [0, 0, 0, 1, 1, 1], 'fun-generation-magazine': [1, 0, 12, 12, 0, 0], 'funewsletter': [0, 0, 0, 0, 0, 3], 'gambler_magazine': [12, 12, 12, 12, 0, 0], 'game-hihyou': [0, 0, 6, 0, 0, 0], 'game-x_mag': [0, 0, 5, 0, 0, 0], 'game_developer_magazine': [0, 3, 11, 11, 4, 2], 'game_exe_magazine': [0, 0, 3, 0, 0, 0], 'game_machine_magazine_jp': [0, 0, 8, 1, 0, 0], 'gamechamp-magazine-ko': [0, 0, 8, 0, 0, 0], 'gamecriticism': [0, 0, 3, 1, 0, 0], 'gamefan-magazine': [19, 24, 6, 13, 13, 0], 'gameland-magazine-rus': [0, 0, 15, 2, 0, 0], 'gamelive-pc-magazine': [0, 0, 0, 0, 3, 0], 'gamemagazinesspanishmisc': [0, 0, 2, 1, 0, 0], 'gamemanuals': [4, 4, 16, 7, 2, 8], 'gamemanuals_ephemera': [0, 0, 1, 0, 2, 1], 'gamepresskits': [0, 1, 0, 0, 3, 2], 'gamepromagazine': [13, 14, 0, 1, 1, 9], 'gamersrepublic-magazine': [0, 0, 3, 0, 0, 0], 'games-workshop-magazine-bg': [0, 0, 7, 0, 0, 0], 'games_magazine': [0, 3, 1, 1, 0, 0], 'gamesbrmagazine': [0, 0, 4, 27, 4, 0], 'gamesmasteritalia': [0, 0, 3, 0, 12, 1], 'gamestmagazine': [30, 27, 26, 0, 0, 0], 'garbage-gazette': [0, 0, 0, 2, 12, 8], 'garden-city-atari-computer-enthusiasts': [6, 6, 6, 6, 3, 2], 'gardnerwebbuniv': [1, 1, 1, 1, 1, 0], 'garynewspaperguild': [0, 0, 0, 0, 4, 1], 'gazetteofindia': [0, 0, 0, 0, 0, 84], 'gazzetta-ufficiale': [0, 0, 51, 0, 0, 27], 'gc-republican': [2, 10, 10, 8, 6, 4], 'geek-br': [0, 0, 5, 6, 11, 13], 'generation4-magazine': [9, 1, 2, 0, 1, 1], 'genus-international-journal-of-invertebratetaxonomy': [0, 0, 0, 0, 1, 3], 'georgebrownarchives': [0, 0, 15, 3, 4, 18], 'giochiperilmiocomputer': [0, 4, 3, 0, 13, 6], 'glastonbury-festival-ephemera': [0, 0, 0, 2, 4, 0], 'glenparkpapers': [0, 1, 0, 0, 5, 3], 'glensidecomputerclub': [5, 1, 3, 0, 1, 0], 'go64-verlang': [0, 0, 0, 5, 8, 0], 'goshen-mennonite-quarterly-review': [0, 0, 1, 1, 0, 1], 'government-documents': [25, 0, 0, 1, 1, 1], 'governmentpublications': [6, 27, 32, 94, 185, 0], 'governorsacademy': [0, 0, 1, 1, 0, 1], 'govpubs_col-3991': [0, 0, 1, 1, 0, 2], 'gpo-reports-executive-office': [2, 1, 0, 1, 0, 0], 'grafton9': [7, 8, 4, 4, 1, 2], 'granite-city-press-record': [0, 0, 4, 150, 0, 0], 'grassrootsmagazine': [0, 0, 0, 5, 0, 0], 'greenbelt-news-review': [0, 0, 2, 0, 48, 0], 'greenfieldcommunitycollege': [0, 0, 3, 5, 1, 0], 'grumman-arc': [0, 0, 3, 12, 0, 3], 'guia-da-internet-mag-pt': [10, 17, 11, 12, 12, 3], 'gujarat-gazette': [0, 0, 0, 0, 18, 20], 'gwulibraries': [13, 12, 2, 8, 8, 10], 'haddonfieldhistory': [0, 0, 4, 4, 4, 4], 'hadleypubliclibrary': [0, 0, 1, 1, 1, 1], 'ham-radio-online-mitchell': [3, 0, 0, 17, 0, 0], 'ham-radio-outlet-catalogs': [2, 2, 2, 2, 2, 1], 'hamilton-publications': [0, 0, 1, 24, 26, 27], 'hampden-county-radio-association': [0, 0, 9, 3, 8, 8], 'hampdendistrictmedicalsociety': [0, 0, 4, 2, 3, 2], 'harpethhall': [0, 0, 8, 9, 9, 8], 'hartford-user-group-exchange': [0, 0, 3, 0, 0, 0], 'hazel-park-arc': [0, 0, 0, 2, 1, 1], 'hboguide': [0, 0, 1, 1, 0, 2], 'hhda-newspapers': [0, 0, 23, 104, 103, 54], 'himachal-pradesh-gazette': [0, 0, 0, 0, 84, 0], 'hindscommunitycollege': [0, 0, 0, 1, 1, 1], 'hinghampubliclibrary': [0, 0, 1, 1, 1, 1], 'historymagazinesmisc': [0, 0, 0, 2, 0, 3], 'hitparaderarchive': [0, 0, 0, 0, 6, 1], 'hobby-consolas-magazine': [0, 0, 8, 0, 0, 0], 'holmesburg-arc': [0, 0, 4, 2, 2, 7], 'homepc-mag-rus': [6, 12, 12, 11, 12, 12], 'hoosier-users-group': [4, 3, 6, 5, 1, 0], 'hp-professional': [10, 12, 12, 12, 9, 0], 'hpjournal': [12, 10, 8, 0, 0, 0], 'hpl-govdocs': [1, 0, 5, 6, 5, 1], 'hpuxusr': [6, 6, 0, 0, 0, 0], 'hyper-magazine': [12, 13, 9, 0, 0, 0], 'ia-a-guru': [3, 0, 0, 0, 0, 0], 'ia-abstract_games_issue': [0, 0, 0, 0, 4, 4], 'ia-at-t-news-vol': [3, 0, 0, 0, 0, 0], 'ia-atari-inside': [4, 0, 0, 0, 0, 0], 'ia-aug': [0, 1, 2, 0, 0, 0], 'ia-bandai-carddass-masters-g-magazine-v': [0, 0, 3, 0, 0, 0], 'ia-billiken-compu': [0, 0, 0, 3, 9, 1], 'ia-bub_gb': [0, 3, 3, 1, 1, 0], 'ia-caras-pc-games': [0, 0, 0, 0, 8, 0], 'ia-casus-belli': [10, 11, 6, 5, 0, 0], 'ia-cbg': [1, 6, 2, 7, 1, 2], 'ia-cd-expert': [2, 5, 0, 0, 0, 0], 'ia-cekit-curso-practico-sobre-mantenimi': [0, 0, 29, 0, 0, 0], 'ia-cge': [0, 3, 0, 0, 0, 0], 'ia-club-nintendo': [0, 0, 2, 1, 0, 0], 'ia-club-playstation': [0, 0, 1, 7, 0, 0], 'ia-commodore-network-magazine-australia': [4, 0, 0, 0, 0, 0], 'ia-computer-games-br': [12, 9, 0, 0, 0, 0], 'ia-computer-publishing': [0, 0, 0, 3, 1, 0], 'ia-computerpress': [2, 4, 0, 0, 0, 0], 'ia-computervalley': [0, 0, 14, 0, 0, 0], 'ia-current-notes-volume': [3, 0, 0, 0, 0, 0], 'ia-cybernet': [10, 10, 2, 0, 0, 0], 'ia-dech_draka': [6, 7, 6, 6, 6, 0], 'ia-dengeki': [0, 0, 0, 1, 3, 0], 'ia-dengeki-dreamcast-vol': [0, 0, 1, 2, 0, 0], 'ia-dengeki-gs-magazine': [0, 0, 4, 1, 0, 0], 'ia-dengeki-pc-engine-issue': [5, 0, 0, 0, 0, 0], 'ia-dicas-truques-para-play-station': [0, 0, 0, 4, 3, 0], 'ia-dos-world': [5, 3, 0, 0, 0, 0], 'ia-dosworld': [5, 0, 0, 0, 0, 0], 'ia-dreamcast-magazine': [0, 0, 1, 5, 0, 0], 'ia-duelist': [2, 3, 5, 0, 0, 0], 'ia-egm': [0, 4, 2, 0, 0, 0], 'ia-electronic-gaming-monthly': [0, 0, 2, 1, 0, 2], 'ia-electronicsnow': [0, 0, 10, 4, 0, 0], 'ia-elektor': [0, 0, 0, 0, 3, 0], 'ia-expert-gamer-issue': [0, 0, 0, 5, 2, 6], 'ia-extreme-playstation': [0, 0, 0, 5, 4, 0], 'ia-famimaga': [0, 0, 4, 0, 0, 0], 'ia-flight_simulator_world_v': [0, 0, 0, 0, 1, 4], 'ia-full_throttle_v': [0, 0, 6, 0, 0, 0], 'ia-game-boy-power': [0, 0, 0, 0, 3, 0], 'ia-game-over-nr': [0, 0, 4, 0, 0, 0], 'ia-game-power-kr': [0, 0, 1, 2, 0, 0], 'ia-game-walker': [0, 0, 3, 0, 0, 0], 'ia-game_attack': [0, 0, 3, 0, 0, 0], 'ia-gameboyplanet': [0, 0, 0, 0, 0, 5], 'ia-gamefan-volume': [1, 5, 0, 0, 1, 0], 'ia-gamegbcmag': [0, 0, 0, 0, 5, 0], 'ia-games-domain-offline': [0, 0, 0, 0, 9, 7], 'ia-games-world-es': [0, 0, 0, 2, 5, 0], 'ia-gamestar': [0, 0, 0, 2, 2, 0], 'ia-gbcmania': [0, 0, 0, 1, 7, 3], 'ia-hmpm': [0, 0, 0, 0, 5, 0], 'ia-in-quest': [0, 0, 2, 1, 0, 0], 'ia-incite-vg': [0, 0, 0, 0, 3, 0], 'ia-incite-video-gaming': [0, 0, 0, 1, 2, 0], 'ia-informatiques-magazine': [2, 3, 0, 0, 0, 0], 'ia-inquest': [2, 2, 3, 0, 1, 0], 'ia-inquest-issue': [2, 1, 0, 0, 0, 0], 'ia-inside-visual-d-base-v': [8, 1, 0, 0, 0, 0], 'ia-intelligent-gamer': [2, 1, 0, 0, 0, 0], 'ia-intelligent-gamer-issue': [7, 1, 0, 0, 0, 0], 'ia-interactivity': [6, 0, 0, 0, 0, 0], 'ia-java_pro_v': [0, 0, 1, 4, 3, 2], 'ia-java_report_v': [0, 0, 0, 4, 0, 0], 'ia-jugemu': [0, 0, 3, 0, 0, 0], 'ia-jugemu-magazine': [0, 0, 4, 0, 0, 0], 'ia-kiberzona': [0, 0, 4, 0, 0, 0], 'ia-kompyuter-i-my': [0, 0, 3, 0, 0, 0], 'ia-konami-magazine': [0, 0, 4, 0, 0, 0], 'ia-lki': [0, 0, 2, 5, 2, 1], 'ia-machome-journal-may': [0, 0, 0, 1, 1, 1], 'ia-maclife-magazine-japan': [0, 0, 0, 12, 0, 0], 'ia-magiaimiecz': [2, 7, 6, 1, 0, 0], 'ia-magnet-br': [0, 0, 1, 3, 3, 0], 'ia-master-games': [0, 0, 3, 10, 9, 4], 'ia-mathpuzzlesmay': [0, 0, 1, 1, 1, 0], 'ia-maximum-the-video-game-magazine-issu': [4, 0, 0, 0, 0, 0], 'ia-mcd-magazine': [4, 3, 3, 4, 0, 0], 'ia-mcdrom': [0, 0, 9, 3, 0, 0], 'ia-mcv': [0, 0, 16, 7, 3, 3], 'ia-mcv-de': [0, 0, 0, 1, 4, 3], 'ia-mean-machines-playstation': [3, 3, 0, 0, 0, 0], 'ia-mega-fun': [0, 0, 5, 1, 0, 0], 'ia-misc': [6, 11, 16, 11, 13, 4], 'ia-mobility': [0, 0, 0, 11, 11, 12], 'ia-monthly-coin-journal-the-coin-op-jou': [0, 0, 8, 0, 0, 0], 'ia-mousecyber': [0, 0, 0, 2, 1, 3], 'ia-msx-info-blad': [2, 6, 2, 0, 1, 4], 'ia-neo': [0, 2, 4, 0, 0, 0], 'ia-nextgamer': [0, 0, 0, 4, 0, 0], 'ia-nicegamesvol': [0, 0, 1, 0, 0, 2], 'ia-nintendo-gamer': [0, 0, 0, 0, 0, 3], 'ia-nintendo-magazine-uk': [0, 0, 5, 0, 0, 0], 'ia-nintendo-official-magazine-uk': [0, 0, 7, 0, 0, 0], 'ia-nintendo-power': [12, 11, 12, 1, 11, 5], 'ia-nintendo-power-advance': [0, 0, 0, 0, 0, 3], 'ia-nintendo-power-advance-issue': [0, 0, 0, 0, 0, 6], 'ia-nintendo-power-issue': [0, 2, 0, 0, 1, 0], 'ia-nintendo-stadium': [0, 0, 4, 0, 0, 0], 'ia-nintendo-world-brasil': [0, 0, 4, 0, 0, 0], 'ia-nom': [0, 0, 0, 0, 0, 5], 'ia-official-australian-play-station': [0, 0, 1, 6, 9, 2], 'ia-official-u-s-play-station': [0, 1, 0, 0, 1, 1], 'ia-official-u-s-playstation': [0, 0, 0, 0, 3, 0], 'ia-official-us-play-station-ziff-davis-': [0, 1, 0, 9, 0, 0], 'ia-oficjalny-polski-playstation-magazyn': [0, 0, 1, 2, 0, 0], 'ia-palmtop-issue': [3, 3, 4, 5, 5, 3], 'ia-pc-actual': [0, 0, 0, 2, 1, 11], 'ia-pc-gaming-nr': [0, 1, 12, 2, 0, 0], 'ia-pc-highscore': [1, 6, 3, 0, 0, 0], 'ia-pc-juegos-pc-gamer': [0, 0, 0, 3, 0, 0], 'ia-pc-novice': [12, 0, 0, 0, 0, 0], 'ia-pc-pilot-issue': [0, 0, 0, 1, 6, 6], 'ia-pc-player-special': [0, 2, 0, 2, 2, 2], 'ia-pc-shareware': [8, 0, 1, 0, 0, 0], 'ia-pc-soluces': [4, 6, 8, 10, 6, 4], 'ia-pc-spiel': [12, 0, 0, 0, 0, 0], 'ia-pc-spiel-special': [4, 0, 0, 0, 0, 0], 'ia-pc-strategy-games-issue': [0, 0, 0, 0, 4, 0], 'ia-pcg': [0, 0, 0, 0, 2, 9], 'ia-pcgameparade': [7, 10, 0, 0, 0, 0], 'ia-pcultra': [0, 0, 0, 4, 0, 0], 'ia-play-station-no': [0, 0, 0, 2, 0, 1], 'ia-play-station-vol': [28, 38, 1, 2, 5, 18], 'ia-playsationmagasinet': [0, 0, 5, 1, 0, 0], 'ia-playstation-magazine': [2, 1, 1, 0, 0, 0], 'ia-playstation-magazine-br': [0, 0, 0, 0, 8, 6], 'ia-playstation-max-es': [0, 0, 0, 5, 0, 0], 'ia-playstation-no': [0, 0, 0, 3, 0, 0], 'ia-playstation-power': [0, 0, 0, 2, 1, 0], 'ia-playstation-revista-oficial-pt': [0, 0, 2, 5, 1, 2], 'ia-playstationforce': [0, 0, 4, 2, 0, 0], 'ia-playstationworld': [0, 0, 0, 5, 1, 0], 'ia-plugnplay-games': [0, 0, 4, 0, 0, 0], 'ia-podvodnaya-lodka': [0, 0, 2, 3, 1, 0], 'ia-ps-club-no': [0, 0, 5, 1, 0, 0], 'ia-psion-user-summer': [2, 1, 0, 0, 0, 0], 'ia-psm': [0, 3, 8, 9, 9, 9], 'ia-revista-dragao-brasil': [5, 0, 0, 0, 0, 0], 'ia-revista-geek': [0, 0, 3, 0, 4, 1], 'ia-runa-e': [1, 3, 5, 3, 2, 1], 'ia-snj': [1, 1, 1, 1, 1, 1], 'ia-spartan': [0, 0, 0, 5, 7, 8], 'ia-spisanie-playstation': [0, 0, 0, 0, 0, 5], 'ia-star_wars_gamer': [0, 0, 0, 0, 10, 0], 'ia-strana-pc-igr': [0, 0, 0, 3, 0, 0], 'ia-stratos': [0, 1, 3, 0, 0, 0], 'ia-superconsole': [0, 0, 4, 2, 0, 0], 'ia-superplay': [0, 0, 5, 11, 0, 0], 'ia-tech-playstation': [0, 3, 0, 0, 0, 0], 'ia-tecnico-en-redes-y-comunicaciones-pa': [0, 0, 0, 0, 41, 0], 'ia-the-basic': [0, 9, 0, 0, 0, 0], 'ia-the-duelist': [2, 3, 6, 9, 0, 0], 'ia-the-playstation': [0, 1, 4, 0, 1, 0], 'ia-top-deck': [0, 0, 0, 1, 2, 0], 'ia-topobyte': [2, 2, 0, 0, 0, 0], 'ia-total-games': [0, 1, 1, 0, 1, 0], 'ia-totalplaystationvol': [0, 0, 3, 0, 0, 0], 'ia-tv-gamer': [0, 7, 0, 0, 0, 0], 'ia-ufficialeplaystationmagazine': [4, 3, 0, 1, 5, 2], 'ia-ultimate-pc': [0, 3, 13, 7, 0, 0], 'ia-used-games-vol': [0, 0, 4, 0, 1, 0], 'ia-videoigry': [0, 0, 4, 0, 0, 0], 'ia-vsixty-four': [0, 0, 3, 0, 0, 0], 'ia-win_dev_jrnl_v': [8, 3, 0, 0, 0, 0], 'ia-xsw-magazine': [0, 0, 5, 6, 3, 0], 'ibm-pc-newsletters': [1, 0, 2, 0, 0, 0], 'igromania-magazine': [0, 0, 8, 2, 0, 0], 'igscalocalgovdocs': [3, 1, 0, 2, 14, 11], 'iia-bulletin': [0, 0, 0, 0, 23, 0], 'il-piccolo': [458, 451, 457, 386, 437, 350], 'il-tender': [3, 4, 4, 4, 4, 4], 'illinoiscollegeofoptometry': [0, 0, 1, 1, 1, 1], 'index-international-statistics': [0, 0, 3, 5, 39, 6], 'index-to-the-journal-of-proceedings-city-council-chicago': [0, 0, 0, 1, 1, 1], 'indiana-room': [0, 0, 2, 1, 0, 1], 'indianaacademyofscience': [0, 0, 0, 1, 1, 1], 'indianapolis-radio-club': [0, 0, 0, 0, 0, 3], 'indianapurduefortwaynestudentnewspaper': [0, 0, 2, 30, 32, 25], 'inputmagazine': [0, 23, 0, 0, 0, 0], 'inputrra': [11, 4, 6, 1, 0, 0], 'insidesolaris': [5, 8, 9, 3, 1, 1], 'insidetheinternet': [1, 1, 1, 1, 0, 0], 'interactionmagazine': [0, 3, 4, 0, 0, 0], 'international-dx': [0, 0, 3, 3, 4, 3], 'internet-underground-vol': [5, 3, 0, 0, 0, 0], 'internet_kalauz': [0, 3, 0, 1, 1, 1], 'internetarchivebooks': [2, 2, 2, 3, 6, 5], 'interzonemagazine': [0, 0, 0, 8, 0, 0], 'ipswichpubliclibrary': [0, 0, 1, 1, 1, 1], 'irish-radio-transmitters-society': [0, 0, 0, 1, 38, 2], 'isd-publications': [0, 0, 0, 2, 4, 1], 'israel-digital-history': [3, 6, 1, 2, 2, 2], 'israeli-metal': [0, 0, 0, 1, 1, 2], 'itc-reports-international-trade': [4, 8, 2, 1, 0, 0], 'iuplibraries': [0, 0, 1, 1, 2, 2], 'jacobedwardslibrary': [0, 0, 1, 1, 0, 1], 'jamesmadisonuniversity': [0, 0, 1, 1, 0, 1], 'jcsmith': [0, 0, 1, 1, 2, 1], 'jhu_news_letter': [26, 25, 25, 25, 24, 25], 'johndobryantschool': [0, 0, 1, 1, 1, 1], 'jolietjuniorcollegelibrary': [0, 0, 0, 1, 1, 1], 'journals_contributions': [0, 0, 0, 7, 14, 11], 'joypad-magazine': [3, 1, 5, 1, 1, 3], 'joystick-magazine-french': [13, 11, 6, 0, 0, 0], 'jprs-reports-china-st': [3, 0, 0, 0, 0, 0], 'jprs-reports-sub-saharan-africa': [22, 0, 0, 0, 0, 0], 'jprs-reports-west-europe': [18, 0, 0, 0, 0, 0], 'juniatacollegearchives': [0, 0, 4, 2, 4, 3], 'kansasstateuniversitylibrariescatalog': [0, 0, 1, 1, 1, 1], 'kansasstateuniversitylibrariesnewspapers': [0, 0, 0, 4, 2, 3], 'kaos-fm': [0, 0, 0, 3, 1, 0], 'kappaalphathetaarchives': [0, 0, 0, 4, 0, 0], 'kentucky-indiana-pc-users-group': [0, 0, 11, 0, 0, 0], 'kidmagazinesmisc': [0, 0, 2, 11, 3, 7], 'konami-look-magazine': [0, 0, 5, 0, 0, 0], 'ksg-archives': [0, 0, 3, 2, 0, 1], 'kvrx-radio': [0, 0, 3, 0, 0, 0], 'la-stampa-newspaper': [357, 352, 357, 355, 312, 335], 'lagrangecollege': [0, 0, 0, 0, 2, 1], 'lakeforestcollege': [0, 0, 0, 1, 1, 2], 'lakehead-arc': [0, 0, 8, 5, 8, 10], 'lanceuniversityofwindsorstudentnewspaper': [1, 1, 1, 1, 1, 1], 'lasalleuniversity': [0, 0, 1, 2, 4, 4], 'lasellcollegewinslowarchives': [0, 0, 1, 1, 1, 2], 'latitude38': [12, 13, 12, 12, 11, 12], 'laurentianuniversitylambda': [24, 26, 24, 25, 25, 17], 'laurentianuniversitylorignaldechainereaction': [9, 7, 5, 11, 6, 8], 'lavenderfilmfestival': [0, 0, 0, 0, 0, 6], 'lawsocietyofuppercanada': [0, 0, 1, 1, 1, 1], 'lc-reports-library-of-congress': [3, 5, 1, 1, 4, 2], 'lcace-news-journal': [0, 2, 9, 11, 11, 10], 'lebanonvalleycollege': [2, 2, 2, 3, 3, 3], 'leeuniversity': [0, 0, 0, 0, 3, 1], 'legislaturesofindia': [0, 0, 0, 1, 0, 5], 'lego-magazines': [0, 0, 0, 15, 0, 5], 'lehigh': [0, 0, 1, 1, 1, 1], 'lehigh-valley-computer-group': [0, 0, 0, 0, 0, 8], 'lehighvalleylgbtcommunityarchive': [0, 0, 2, 2, 1, 3], 'lerempartwindsorontario': [12, 7, 12, 12, 12, 12], 'lexingtonhighschool': [0, 0, 9, 0, 0, 0], 'leys-news': [4, 5, 4, 4, 2, 0], 'library_of_congress': [2, 1, 1, 0, 0, 0], 'licking-county-computer-society': [0, 2, 3, 0, 0, 0], 'lickwilmerding': [0, 0, 0, 1, 1, 1], 'lifestylemagazines_misc': [0, 0, 0, 9, 0, 0], 'lima-99-4a-users-group': [10, 7, 0, 0, 0, 0], 'lincolnpubliclibrary': [0, 0, 1, 1, 1, 1], 'linux-magazine-it': [0, 0, 0, 2, 7, 6], 'literacy-bc': [0, 0, 0, 7, 0, 0], 'littleredshopmuseum': [0, 0, 1, 1, 1, 1], 'living-orthodoxy': [0, 0, 0, 4, 0, 0], 'loadstarletter': [0, 0, 5, 0, 0, 0], 'loc-congressional-research-service': [0, 0, 0, 0, 2, 2], 'longnow': [0, 0, 0, 13, 0, 0], 'losaltos': [0, 0, 3, 4, 3, 4], 'louisianastateuniversity': [0, 0, 1, 2, 3, 2], 'louisianaunitedmethodistwomen': [0, 0, 1, 1, 2, 1], 'lr-reports-labor-relations': [1, 1, 1, 1, 1, 1], 'lrtsarchive': [4, 4, 4, 4, 4, 4], 'luciusbeebememoriallibrary': [0, 0, 1, 1, 1, 1], 'lunita_newspaper': [258, 350, 341, 343, 222, 275], 'lymeartassociation': [0, 0, 5, 4, 4, 10], 'lyons-family-association': [4, 3, 3, 4, 4, 4], 'mac-week-v': [37, 0, 0, 0, 0, 0], 'macaddict': [5, 12, 12, 12, 12, 12], 'macbooks': [12, 4, 9, 6, 8, 1], 'macleansmagazine': [0, 0, 0, 17, 0, 0], 'macmania': [10, 12, 12, 12, 13, 12], 'macuser': [11, 9, 0, 0, 0, 0], 'macweekmagazine': [6, 0, 0, 0, 0, 0], 'macworld': [9, 13, 17, 16, 13, 12], 'mad-mac-users-group': [0, 0, 0, 0, 0, 10], 'magazine-internetworld': [0, 0, 2, 6, 6, 0], 'magazine-xakep': [0, 0, 0, 0, 10, 12], 'magazine_clippings': [0, 5, 7, 14, 12, 12], 'magazine_contributions': [7, 4, 3, 15, 13, 7], 'magazine_packs': [0, 0, 0, 0, 3, 4], 'magazine_rack_misc': [2, 1, 0, 16, 0, 2], 'magic-lantern-society': [0, 0, 0, 4, 0, 0], 'mahoningcountymedicalsociety': [3, 1, 1, 4, 0, 0], 'main-line-computer-users-group': [0, 12, 12, 12, 12, 12], 'maldenpubliclibrary': [0, 0, 1, 1, 1, 1], 'manitoba-unix-user-group': [0, 0, 4, 0, 0, 0], 'mansfieldu': [2, 2, 3, 2, 5, 4], 'manuals_apple': [1, 1, 1, 0, 0, 0], 'manuals_compaq': [0, 0, 2, 1, 0, 0], 'manuals_contributions': [9, 6, 5, 16, 18, 14], 'manuals_sony': [0, 0, 0, 4, 3, 0], 'manuals_various': [6, 11, 14, 6, 37, 17], 'marin-ars': [0, 0, 0, 0, 0, 3], 'marshillcollege': [0, 0, 1, 1, 1, 1], 'martlet': [0, 0, 14, 31, 29, 30], 'massachusettscollegeofliberalarts': [0, 0, 2, 2, 2, 0], 'massasoitcommunitycollege': [0, 0, 1, 1, 0, 1], 'mat-su-monitor': [9, 4, 5, 0, 2, 0], 'maximmagazine': [0, 1, 5, 0, 6, 1], 'maximumrnr': [11, 9, 12, 8, 8, 3], 'mcentegarthall': [0, 0, 1, 0, 1, 1], 'mcgilluniversity': [0, 12, 72, 73, 77, 41], 'mcmicrocomputer': [13, 11, 11, 11, 11, 6], 'medfieldpubliclibrary': [0, 0, 1, 1, 0, 1], 'mediacatalogs': [0, 0, 0, 1, 0, 2], 'mediahistory': [0, 0, 0, 2, 1, 1], 'medicalheritagelibrary': [2, 2, 2, 1, 1, 1], 'meekinslibrary': [0, 0, 1, 1, 1, 1], 'megaconsole': [0, 0, 5, 0, 0, 0], 'megahertz-magazine': [0, 0, 0, 0, 0, 10], 'memorialhalllibrary': [0, 0, 1, 1, 1, 1], 'mensmagazines_post70s': [93, 100, 70, 49, 74, 46], 'messingaboutinboats': [0, 0, 24, 24, 24, 24], 'methodistuniversity': [0, 0, 1, 1, 0, 1], 'mgharchivesnewsletters': [0, 0, 1, 1, 1, 1], 'mgpl-newsletter': [0, 0, 0, 5, 0, 0], 'mhlandovernewspapers': [0, 0, 19, 52, 52, 52], 'michael-redhead-archive': [1, 0, 1, 1, 2, 0], 'micombasic': [12, 17, 21, 20, 12, 12], 'microfiche': [185, 14, 37, 108, 413, 87], 'microlog': [1, 26, 33, 111, 525, 70], 'micromania-magazine': [0, 1, 1, 1, 0, 0], 'microtimes': [2, 1, 7, 1, 0, 1], 'microtimesissue': [8, 11, 7, 0, 0, 0], 'mid-atlantic-thoroughbred': [0, 0, 1, 13, 1, 1], 'mid-cities-pc-users-group': [0, 0, 0, 0, 5, 10], 'middleboroughpubliclibrary': [0, 0, 1, 1, 1, 2], 'middleburycollege': [0, 0, 1, 23, 25, 27], 'milfordtownlibrary': [0, 0, 1, 1, 1, 1], 'militaryhistorymagazines': [0, 0, 0, 1, 1, 3], 'millsapscollege': [2, 2, 2, 2, 2, 1], 'milwaukee-area-99-4-users-group': [0, 0, 0, 6, 0, 0], 'milwaukee-radio-amateurs-club': [0, 0, 1, 0, 2, 0], 'minnegazette_and_related': [0, 0, 0, 4, 0, 0], 'minorityhealth': [2, 1, 5, 4, 13, 5], 'miscanimemangamagazines': [41, 57, 92, 92, 101, 46], 'miscelectronicsmagazines': [13, 11, 12, 12, 0, 1], 'mischobbymagazines': [6, 18, 13, 10, 9, 1], 'misericordiauniversity': [0, 0, 0, 0, 2, 2], 'mississippilawjournal': [0, 0, 0, 0, 3, 0], 'missouristatepublications': [1, 0, 14, 38, 40, 49], 'mitlibraries': [0, 0, 0, 0, 0, 3], 'mittechnologyreview': [8, 8, 4, 6, 6, 10], 'mix-magazine': [1, 0, 2, 1, 9, 1], 'mobilebeatmagazine': [7, 7, 7, 6, 0, 0], 'modelairplanenews': [0, 0, 0, 12, 12, 12], 'moderndrummer': [12, 12, 12, 12, 0, 0], 'modernmilitiamaninternetg': [0, 6, 0, 0, 0, 0], 'mom-guess-what': [0, 0, 16, 17, 21, 22], 'monitor-mag-ger': [4, 4, 4, 3, 4, 3], 'monroe-institute-hsj-tmij': [0, 0, 0, 0, 4, 3], 'montanastatelibrary': [7, 12, 37, 69, 59, 53], 'monterey-bay-users-group': [0, 12, 8, 11, 12, 11], 'montereymasslibrary': [0, 0, 1, 0, 10, 12], 'montgomerybellacademy': [1, 1, 1, 1, 1, 1], 'montreatcollege': [0, 0, 0, 0, 2, 2], 'morseinstitutelibrary': [0, 0, 1, 1, 1, 1], 'mountsaintmarysuniversity': [0, 0, 0, 1, 2, 0], 'mountsinaiarchives': [0, 0, 1, 1, 1, 0], 'msa_sc': [0, 0, 0, 4, 0, 0], 'mssu-archives': [0, 0, 2, 25, 2, 2], 'mtwachusettcc': [0, 0, 2, 1, 1, 1], 'museumofcomparativezoology': [0, 0, 0, 3, 1, 4], 'museumofperformanceanddesign': [0, 0, 7, 7, 4, 6], 'musicmagazinesmisc': [6, 4, 6, 27, 8, 8], 'n64magazine': [0, 0, 2, 1, 3, 0], 'n64promagazine': [0, 0, 5, 0, 0, 0], 'napa-valley-personal-computer-users-group': [0, 0, 0, 0, 0, 9], 'nasa-reports-areonautics-space': [0, 0, 0, 0, 0, 3], 'nasa_ntrs_archive': [20, 7, 7, 53, 103, 102], 'nasa_techdocs': [3, 1, 6, 3, 12, 6], 'national-dragon-users-group': [0, 0, 4, 7, 0, 0], 'national-radio-club-dx-news': [0, 0, 0, 0, 30, 0], 'national-sporting-library-and-museum-newsletters': [0, 0, 4, 2, 3, 2], 'nations-business': [13, 13, 13, 4, 0, 0], 'navalpostgraduateschoollibrary': [33, 39, 15, 34, 34, 53], 'ncaa-news': [16, 0, 0, 0, 0, 0], 'ncagritechuniv': [0, 0, 1, 1, 0, 2], 'nccentral': [0, 0, 1, 1, 1, 0], 'ncchurchreligiousbodyhistories': [0, 0, 0, 1, 2, 1], 'ncdhc': [0, 0, 5, 5, 3, 4], 'ncmeetingsproceedingsconferencereports': [0, 0, 0, 0, 0, 8], 'ncunc': [1, 1, 1, 1, 0, 1], 'ncwesleyancollege': [0, 0, 1, 1, 1, 2], 'neo-plus-magazine-pol': [0, 0, 5, 1, 0, 0], 'neogeofreakjp': [0, 0, 4, 0, 0, 0], 'netmagazine': [0, 0, 0, 0, 0, 6], 'new-orleans-personal-computer-club': [0, 0, 3, 0, 0, 0], 'new-zealand-censorship': [0, 0, 2, 2, 1, 3], 'newamberolagraphic': [0, 0, 0, 3, 0, 0], 'newarkcitydocs': [0, 0, 0, 1, 1, 1], 'newarkyearbooks': [0, 0, 0, 0, 0, 12], 'newbedfordfreegreaternewbedfordvoctechyearbooks': [0, 0, 1, 1, 1, 1], 'newbedfordfreenewbedfordhighschoolyearbooks': [0, 0, 2, 2, 0, 1], 'newbedfordfreestandardtimesobitindexes': [0, 0, 0, 1, 1, 1], 'newiham': [1, 0, 0, 3, 0, 0], 'newjerseydepartmentoftransportationresearchlibrary': [0, 0, 0, 2, 2, 2], 'newjerseymilitianewsletter': [15, 20, 16, 16, 12, 12], 'newmannumismatic': [0, 0, 54, 62, 79, 60], 'newsletters_inbox': [3, 2, 1, 15, 0, 5], 'newsmagazinesmisc': [3, 4, 2, 0, 1, 3], 'newspaper_clippings': [0, 0, 2, 1, 0, 0], 'newspapers_miscellaneous': [258, 234, 270, 260, 260, 211], 'newtekniques': [0, 4, 6, 0, 2, 0], 'newtonfreelibraryma': [0, 0, 0, 3, 12, 13], 'newyorkstatedepartmentoftransportation': [0, 1, 0, 1, 1, 1], 'nextgeneration': [0, 0, 5, 0, 0, 0], 'nfl-media-guides': [0, 0, 1, 1, 0, 7], 'nhml_london': [7, 8, 8, 11, 9, 8], 'niaaa-nihlibrary': [0, 0, 1, 1, 1, 0], 'niagaranews': [0, 0, 0, 0, 15, 0], 'nickelodeonmagazine': [0, 0, 0, 4, 0, 0], 'nicolai-woodenko-library': [1, 1, 0, 0, 6, 1], 'nihlibrary': [1, 0, 0, 0, 0, 4], 'nistir': [5, 2, 1, 12, 6, 8], 'nistjournalofresearch': [1, 1, 0, 2, 9, 1], 'nistspecialpublications': [3, 1, 3, 4, 1, 2], 'noranda': [7, 5, 2, 0, 0, 0], 'north-orange-county-computer-club': [0, 0, 4, 0, 0, 0], 'north-shore-arc': [0, 0, 0, 0, 3, 0], 'north-texas-pc-users-group': [11, 12, 12, 12, 18, 16], 'northadamspubliclibrary': [0, 0, 1, 1, 1, 1], 'northeastern': [0, 0, 0, 7, 2, 5], 'northern-neck-computer-users-group': [0, 0, 0, 0, 0, 11], 'northernessexcc': [0, 0, 0, 0, 3, 1], 'northmissionnews': [0, 1, 0, 0, 12, 2], 'northshorecountrydayschool': [1, 0, 3, 3, 0, 2], 'northwest_horticulture': [1, 1, 3, 1, 0, 1], 'northwesternstate': [0, 0, 3, 3, 1, 2], 'northwesternuniversity': [0, 0, 1, 1, 0, 1], 'nours-magazine-complete': [0, 0, 4, 0, 0, 0], 'nwmissourian': [0, 0, 12, 27, 34, 35], 'ny_botanical_garden': [1, 2, 2, 4, 4, 2], 'nyamlibrary': [0, 0, 3, 1, 1, 0], 'nz-nzbkpr': [0, 0, 0, 0, 0, 13], 'oakhamhistoricalmuseum': [0, 0, 1, 1, 0, 1], 'oakwooduniversity': [0, 0, 1, 1, 1, 1], 'oapen-library': [0, 0, 0, 1, 0, 2], 'ocarc': [0, 0, 0, 0, 12, 0], 'oes-races-bulletin': [0, 0, 0, 0, 41, 45], 'offbeatmagazine': [0, 0, 0, 10, 9, 10], 'officialnzplaystationmagazine': [0, 0, 0, 2, 7, 4], 'officialplaystationmagazine-rus': [0, 0, 8, 1, 0, 1], 'officialplaystationmagazine_au': [0, 4, 3, 21, 24, 6], 'officialukplaystationmagazine': [0, 10, 2, 4, 10, 6], 'officialusplaystationmagazine': [0, 4, 4, 14, 10, 10], 'ohiouniversitylibraries': [0, 0, 1, 1, 1, 3], 'ohxmagazine': [0, 0, 1, 2, 1, 1], 'omote': [2, 1, 2, 3, 6, 3], 'ongovedudocs': [0, 0, 0, 1, 1, 4], 'onspecmagazine': [0, 0, 0, 4, 0, 0], 'ont-attorneygen-reports': [0, 0, 2, 3, 2, 2], 'ontario_college_art_design': [0, 0, 3, 3, 1, 0], 'ontariogovernmenttelephonedirectory': [0, 1, 1, 1, 1, 1], 'opensource': [97, 89, 95, 218, 206, 159], 'opentextbooklibrary': [0, 0, 0, 1, 1, 4], 'orange-coast-ibm-pc-user-group': [2, 9, 7, 0, 0, 0], 'orange-county-ibm-pc-users-group': [0, 0, 11, 0, 0, 0], 'orphanedcomputerandgame': [0, 1, 6, 2, 0, 0], 'os2-voice-newsletter': [0, 7, 12, 3, 0, 0], 'osr-archives': [0, 0, 3, 4, 0, 0], 'ostasiatiska': [0, 0, 0, 1, 1, 1], 'otaku-archive': [1, 1, 1, 3, 0, 0], 'ottawa-pc-users-group': [8, 9, 10, 10, 10, 10], 'otufm53esprit': [0, 0, 0, 4, 1, 2], 'oz-soccer-annuals': [0, 0, 0, 0, 0, 4], 'oz-soccer-mags': [0, 0, 0, 5, 0, 0], 'oz50mhz-dx-bulletin': [0, 0, 0, 0, 23, 0], 'packet-radio': [0, 2, 1, 0, 3, 1], 'pagina-12-collection': [0, 126, 349, 0, 263, 282], 'palmbeachstate': [0, 0, 0, 1, 10, 0], 'palmerpubliclibrary': [0, 0, 1, 1, 1, 1], 'paradoxism': [0, 0, 0, 0, 2, 1], 'parkavenuesynagoguebulletins': [0, 0, 0, 0, 9, 0], 'pc-action-mag-ger': [12, 11, 12, 12, 12, 13], 'pc-club-magazine-bg': [0, 0, 0, 0, 3, 12], 'pc-computing-magazine': [9, 1, 0, 0, 0, 0], 'pc-gamer': [6, 5, 8, 6, 15, 2], 'pc-games': [8, 14, 11, 13, 12, 0], 'pc-mag-': [0, 18, 22, 22, 0, 0], 'pc-magazin-eu': [12, 12, 12, 0, 0, 0], 'pc-mania-magazine-bg': [0, 0, 0, 0, 14, 12], 'pc-master': [0, 0, 0, 0, 8, 12], 'pc-review': [12, 5, 1, 0, 0, 0], 'pc_computing': [0, 1, 4, 0, 0, 0], 'pcbug-of-naples': [0, 0, 4, 0, 0, 0], 'pcenginefan': [12, 2, 0, 0, 0, 0], 'pcjoker-magazine-ger': [8, 9, 10, 13, 9, 2], 'pcmaster-mag-gk': [0, 0, 3, 11, 2, 1], 'pcnews-clubcomputer': [5, 5, 7, 0, 0, 0], 'pcopen_italian': [11, 11, 11, 11, 11, 11], 'pcplayer_germany': [12, 12, 12, 12, 13, 6], 'pcpowerplay': [2, 7, 12, 12, 12, 9], 'pcxl': [0, 0, 3, 12, 6, 0], 'pczonemagazine': [5, 4, 5, 13, 13, 13], 'pdfymirrors': [0, 0, 1, 1, 0, 1], 'peabodyinstitutelibrary': [0, 0, 1, 1, 1, 1], 'peacecollege': [0, 0, 1, 1, 1, 1], 'peekskill-cortlandt-ara': [0, 0, 0, 0, 10, 0], 'peel': [0, 0, 0, 1, 1, 1], 'peel_newspapers': [0, 0, 0, 0, 100, 102], 'pemamericanneptune': [0, 0, 4, 4, 0, 3], 'pennsylvaniahorticulturalsociety': [0, 0, 1, 2, 1, 2], 'periodici-storici-friulani': [0, 1, 1, 1, 1, 1], 'personal-computer-club-of-toronto': [0, 0, 4, 0, 0, 0], 'photographymagazinesmisc': [1, 0, 1, 6, 0, 0], 'pi4wno-bulletin': [0, 0, 0, 0, 0, 5], 'picture-dx-bulletin': [0, 0, 0, 0, 5, 0], 'pioneermagazineutah': [0, 0, 0, 4, 0, 0], 'pixelmagazine': [0, 0, 4, 0, 0, 0], 'planetgameboy': [0, 0, 0, 4, 5, 0], 'planetplaystation': [0, 0, 0, 0, 0, 9], 'playmagazine': [0, 0, 4, 3, 0, 0], 'playmetermagazine': [1, 1, 5, 0, 0, 0], 'playonlinemagazine': [0, 0, 5, 11, 12, 4], 'playstation-archive': [3, 2, 8, 2, 3, 8], 'playstation-plus-magazine': [0, 0, 0, 3, 10, 0], 'playstationmanuals': [0, 0, 0, 26, 0, 7], 'plymouthpubliclibrary': [0, 0, 1, 1, 1, 1], 'polishpublicdomain': [1, 0, 0, 2, 1, 2], 'politicalmagazinesmisc': [0, 1, 0, 14, 3, 0], 'popularmechanics': [0, 2, 4, 0, 0, 0], 'potomac-valley-radio-club': [0, 0, 0, 0, 11, 0], 'potreroview': [0, 0, 0, 2, 3, 1], 'powerplaymagazine': [13, 12, 16, 12, 4, 2], 'pr-reports-president-usa': [0, 0, 2, 2, 3, 1], 'practical-internet': [0, 0, 0, 1, 2, 0], 'practicalinternet': [0, 0, 0, 0, 0, 8], 'prettygoodprivacy': [1, 3, 0, 0, 0, 0], 'princeton': [0, 0, 1, 1, 15, 2], 'princeton-pc-users-group': [0, 0, 8, 0, 12, 11], 'pro-football-preview': [1, 1, 1, 1, 1, 0], 'programming_books': [6, 3, 1, 3, 1, 2], 'project6616-secucc': [0, 0, 0, 5, 0, 0], 'prosportsmediaguides': [0, 15, 40, 1, 2, 22], 'psextreme-magazine': [0, 0, 9, 2, 0, 0], 'psm-magazine': [0, 3, 16, 2, 0, 1], 'pspro-magazine': [2, 15, 13, 14, 8, 0], 'ptua-news': [0, 0, 0, 0, 0, 5], 'pub_billfish-newsletter': [0, 0, 1, 1, 0, 1], 'pub_biochemical-and-biophysical-research-comms': [0, 0, 0, 13, 11, 1], 'pub_bj-psych': [0, 0, 0, 2, 2, 2], 'pub_bottomfish-seamount-groundfish-fisheries-annual-report': [0, 0, 2, 1, 1, 1], 'pub_california-history': [0, 0, 1, 1, 0, 1], 'pub_cambridge-law-journal': [0, 0, 0, 1, 1, 1], 'pub_computerworld': [52, 51, 51, 51, 51, 51], 'pub_eni-bulletin': [0, 0, 0, 1, 1, 1], 'pub_journal-of-solid-state-chemistry': [0, 0, 0, 0, 4, 0], 'pub_kew-bulletin': [0, 0, 0, 0, 5, 0], 'pub_pacific-islands-fishery-news': [0, 0, 0, 0, 3, 0], 'publiclibraryofbrookline': [0, 0, 1, 1, 1, 1], 'publicsafetycode': [1, 2, 0, 9, 7, 11], 'pubmed': [0, 0, 0, 0, 3, 0], 'pulp_misc_fantasy': [6, 5, 6, 6, 0, 0], 'purdueuniversitynorthwestlibrary': [0, 0, 0, 0, 0, 6], 'qcwa': [0, 0, 0, 0, 4, 0], 'radio-hf': [0, 0, 0, 5, 12, 14], 'radiocontrolcaraction': [12, 12, 12, 12, 12, 12], 'radioheadephemera': [0, 0, 0, 0, 1, 2], 'radiomagazinesmisc': [26, 18, 7, 2, 5, 2], 'rceme': [0, 0, 0, 2, 2, 2], 'readerservice': [0, 0, 0, 1, 1, 1], 'redeemeruniversitycollection': [0, 0, 0, 14, 0, 0], 'reference': [1, 0, 0, 1, 0, 1], 'region_of_peel_archives_at_pama': [0, 0, 0, 1, 0, 3], 'region_of_peel_fonds': [0, 0, 0, 0, 3, 0], 'release-1.0': [0, 0, 4, 1, 0, 0], 'repeater-journal': [0, 0, 0, 4, 4, 4], 'reset-magazine': [0, 0, 8, 0, 0, 0], 'review-of-international-broadcasting': [2, 2, 0, 0, 0, 0], 'revista-do-cd-rom-pt': [15, 12, 16, 10, 5, 4], 'revistadreamcast': [0, 0, 0, 0, 13, 0], 'rfcseries': [2, 1, 0, 1, 9, 19], 'riceuniversity': [0, 0, 1, 1, 1, 1], 'richmondreview': [0, 1, 0, 0, 12, 2], 'rma-concordia-publications': [5, 4, 17, 12, 9, 19], 'roanokechowancommunitycollege': [0, 0, 0, 0, 2, 1], 'robarts': [1, 0, 1, 0, 1, 1], 'robelle-whats-up-documentation': [0, 0, 4, 0, 0, 0], 'rochester-dx': [0, 0, 0, 0, 9, 0], 'rockland-pc-users-group-ny': [0, 8, 10, 5, 3, 8], 'rockymountainrailroad': [0, 0, 0, 12, 0, 2], 'roctobermagazine': [0, 0, 0, 3, 0, 0], 'roll-tide': [0, 0, 0, 9, 0, 0], 'rolling-stone': [2, 0, 4, 1, 3, 1], 'romannualreports': [0, 0, 1, 1, 1, 1], 'romulus-library-newspapers': [0, 0, 2, 13, 12, 0], 'rotolo-articles': [0, 0, 0, 0, 4, 4], 'roxburycommunitycollegelibrary': [0, 0, 0, 0, 1, 2], 'rttyjournal': [0, 0, 0, 0, 3, 0], 'rushuniversitymedicalcenter': [0, 0, 0, 0, 3, 1], 'russian-amateur-radio': [2, 3, 3, 3, 4, 0], 'rvi-radio-world': [22, 1, 0, 0, 0, 4], 'sacred-dance-guild': [3, 3, 3, 4, 3, 3], 'sacredhearthighschool': [0, 0, 1, 1, 0, 1], 'saintjoemagazines': [0, 0, 2, 3, 2, 3], 'saintjoenewspapers': [0, 0, 0, 5, 11, 12], 'saintleouniversity': [0, 0, 0, 7, 6, 9], 'salis': [0, 0, 0, 0, 14, 6], 'salisburyuniversitylibrariesnabbresearchcenter': [0, 0, 0, 0, 4, 0], 'samforduniversity': [1, 1, 1, 1, 1, 1], 'san-bernardino-microwave-society': [0, 0, 0, 0, 12, 0], 'sandhills_reference_series': [0, 0, 0, 1, 1, 1], 'sandwich-computer-users-group': [0, 0, 0, 0, 12, 12], 'sanfranciscopubliclibrary': [0, 0, 2, 2, 6, 6], 'sarasota-technology-users-group': [11, 11, 12, 12, 10, 12], 'sarl-news': [0, 0, 0, 0, 0, 6], 'saturn-fan-magazine': [0, 0, 8, 0, 0, 0], 'savetz_articles': [15, 8, 12, 19, 36, 29], 'schmidtvsaip': [0, 0, 0, 0, 11, 14], 'science_fiction_mags': [0, 0, 0, 5, 0, 0], 'scituatetownlibrary': [0, 0, 1, 1, 1, 1], 'scoug-os2-for-you': [12, 12, 12, 12, 12, 12], 'sdforum': [0, 0, 0, 0, 0, 3], 'sdtimes': [0, 0, 0, 0, 19, 24], 'secretservicemagazine': [12, 12, 1, 2, 1, 10], 'secucchistory': [0, 0, 0, 5, 0, 0], 'sega-saturn-magazine': [0, 0, 8, 0, 0, 0], 'segadreamcastmanuals': [0, 0, 0, 0, 0, 9], 'segasaturn-magazine-jp': [0, 0, 9, 0, 0, 0], 'selwynhouseschool': [0, 0, 0, 0, 3, 1], 'servantsofknowledge': [0, 0, 6, 8, 21, 31], 'sewanee': [3, 3, 3, 2, 3, 2], 'sfaanewsletters': [0, 0, 5, 7, 0, 2], 'shakerite-archive': [8, 7, 7, 8, 8, 8], 'sharewaresolutionsii': [4, 4, 2, 1, 0, 0], 'sharonpubliclibrary': [0, 0, 1, 1, 1, 1], 'sheltonstatecourier': [0, 2, 17, 19, 17, 1], 'shepherduniversity': [0, 0, 0, 0, 2, 1], 'sikkim-gazette': [0, 0, 0, 0, 4, 0], 'simi-valley-computer-users-group': [0, 4, 7, 9, 10, 10], 'simonfairfieldpubliclibrary': [0, 0, 1, 1, 1, 1], 'simonschwartzman': [1, 0, 0, 0, 1, 1], 'slo-bytes-pc-users-group': [12, 11, 11, 0, 0, 0], 'smartcomputing': [0, 0, 5, 5, 5, 14], 'smith-college-radio': [0, 0, 0, 3, 0, 1], 'smithsonian': [0, 0, 0, 1, 1, 1], 'snag-metalsmith': [0, 0, 0, 0, 5, 0], 'snhsnewsletter': [0, 0, 0, 3, 0, 0], 'snslibrary': [0, 0, 0, 1, 1, 1], 'socialist-worker-ireland-newspapers': [28, 22, 28, 0, 8, 27], 'socialist-worker-newspaper': [0, 5, 14, 1, 0, 0], 'societa-storica-litorale': [0, 0, 0, 6, 0, 0], 'software-gids-magazine': [9, 1, 0, 0, 0, 0], 'softwareboxart': [0, 0, 0, 0, 5, 0], 'softworldmagazine': [0, 0, 1, 0, 1, 1], 'solplan-review': [0, 0, 0, 6, 2, 6], 'sonyplaystation2manuals': [0, 0, 0, 0, 2, 2], 'southeastern-michigan-computer-organization': [0, 0, 11, 0, 0, 0], 'southeastern-wisconsin-windows-user-group': [0, 0, 0, 0, 0, 3], 'southernadventist': [0, 0, 2, 2, 2, 3], 'southernillinoisunivcarbondale': [0, 0, 2, 1, 3, 2], 'space-atari': [0, 0, 5, 0, 0, 0], 'sparrowsnestlibrary': [54, 36, 30, 25, 21, 22], 'spiritualfrontiersncarchive': [0, 0, 0, 0, 3, 0], 'sportsmagazines_misc': [1, 0, 0, 15, 9, 8], 'sryearbooks': [0, 0, 0, 0, 0, 4], 'ssccchronicle': [0, 10, 22, 0, 18, 5], 'st-report': [0, 0, 8, 0, 0, 0], 'standrewspresbyteriancollege': [0, 0, 1, 1, 1, 3], 'stanford-palo-alto-macintosh-users-group': [0, 0, 9, 7, 0, 4], 'statedocs_maine': [0, 0, 0, 0, 9, 0], 'statelibraryandarchivesofflorida': [0, 0, 9, 10, 10, 11], 'statelibrarynorthcarolina': [4, 10, 3, 5, 3, 3], 'statisticscanada': [0, 8, 1, 0, 0, 0], 'stereo-review': [0, 11, 0, 0, 0, 0], 'stereoworldmagazine': [0, 0, 0, 0, 6, 6], 'sterling-heights-computer-club': [0, 0, 10, 0, 0, 0], 'storrslibrary': [0, 0, 1, 1, 1, 1], 'stoutonia': [1, 1, 1, 1, 1, 0], 'strategyguides': [4, 3, 1, 1, 3, 8], 'studiesinconsciousness': [0, 0, 0, 7, 8, 4], 'stv-triethoctamly': [1, 1, 2, 0, 1, 0], 'suarchives': [1, 1, 2, 26, 25, 7], 'subterranea': [0, 0, 0, 3, 0, 0], 'suburban-chicago-atarians': [0, 0, 4, 1, 0, 0], 'sunybroomecc': [0, 0, 0, 0, 2, 2], 'super-power-magazine-fin': [0, 0, 7, 2, 0, 0], 'supergamepowerbr': [0, 0, 5, 0, 0, 0], 'surfpinebreezenews': [0, 0, 4, 3, 0, 2], 'susquehannauniversity': [1, 1, 1, 0, 2, 1], 'svoboda_newspaper': [0, 0, 16, 0, 0, 18], 'swampscottpubliclibrary': [0, 0, 1, 1, 1, 1], 'swedishamerican': [0, 0, 0, 1, 1, 1], 'sweetbriarcollege': [0, 0, 1, 2, 4, 5], 'swiat-gier-komputerowych': [0, 0, 11, 0, 0, 0], 'swimnews': [0, 0, 0, 0, 8, 0], 'tamil-nadu-legislature': [2, 0, 0, 1, 1, 4], 'tampa-bay-computer-society': [0, 0, 6, 0, 0, 0], 'tampa-pc-users-group': [0, 0, 12, 0, 0, 0], 'tapr-meetings': [23, 23, 22, 12, 22, 9], 'tasova-gazetesi': [1, 1, 1, 1, 0, 3], 'tattersallsclubsydney': [0, 0, 0, 12, 0, 0], 'taxonomyarchive': [0, 3, 2, 1, 13, 12], 'tayloruniversity': [0, 0, 0, 0, 4, 2], 'tcplquincyannualreports': [0, 0, 1, 1, 1, 1], 'tednelsonarchive': [0, 1, 1, 0, 1, 0], 'tegen-de-kwakzalverij': [5, 5, 5, 5, 6, 6], 'telnet-news-n2fnh': [0, 0, 0, 0, 6, 0], 'texas-instruments-brisbane-user-group': [4, 6, 3, 3, 0, 0], 'thayerpubliclibrary': [0, 0, 2, 2, 1, 2], 'the-bucknellian': [0, 0, 1, 1, 1, 0], 'the-computer-journal': [3, 1, 1, 0, 0, 0], 'the-games-machine-italia': [0, 0, 12, 7, 0, 1], 'the-wire-magazine': [0, 0, 0, 11, 0, 0], 'the_times_news_idaho_newspaper': [0, 0, 0, 0, 365, 0], 'thecomputermuseumarchive': [0, 3, 1, 0, 0, 0], 'thegatewayarchive': [0, 0, 14, 69, 68, 67], 'thehillandalenews': [0, 0, 0, 4, 3, 4], 'themodernmilitiamansinter': [0, 3, 2, 0, 0, 0], 'themuhlenbergweekly': [0, 0, 1, 1, 1, 0], 'theplanetaryreport': [0, 0, 0, 6, 0, 0], 'theses-and-dissertations': [0, 0, 0, 4, 2, 2], 'thetrusteesofreservations': [0, 0, 1, 1, 2, 1], 'theweeklystandard': [0, 0, 0, 14, 0, 0], 'thezeropage': [0, 0, 5, 2, 0, 0], 'thinkdigit_magazine': [0, 0, 0, 1, 0, 7], 'thisoldhousemagazine': [0, 0, 0, 9, 0, 0], 'thoreausociety': [0, 0, 1, 1, 0, 1], 'ti-99-4a-user-group-uk': [0, 0, 4, 0, 0, 0], 'timemagazines': [0, 0, 0, 3, 0, 0], 'tipsandtricksmag': [0, 0, 3, 8, 0, 0], 'titusville-arc': [0, 0, 0, 0, 12, 0], 'tjcnewspapers': [0, 0, 0, 11, 12, 9], 'toronto': [4, 13, 24, 58, 111, 1], 'totalamiga': [0, 0, 2, 2, 3, 2], 'totalgameboy': [0, 0, 1, 7, 12, 17], 'townoffairhaven': [0, 0, 1, 1, 1, 1], 'townofmerrimac': [0, 0, 1, 1, 1, 1], 'townofnorthfield': [0, 0, 1, 1, 1, 1], 'townoforange': [0, 0, 1, 0, 1, 1], 'towntopicscollection': [52, 53, 52, 40, 22, 52], 'towsonuniversity': [0, 0, 2, 0, 2, 2], 'tpug_newsletter': [0, 0, 5, 0, 0, 0], 'transportationmagazinesmisc': [0, 0, 0, 8, 0, 1], 'travelmagazinesmisc': [8, 7, 8, 11, 4, 1], 'treasurylibraryconsortium': [1, 0, 1, 1, 1, 1], 'trenton-computer-festival': [0, 0, 0, 1, 3, 3], 'tulsa-computer-society': [4, 12, 6, 0, 0, 0], 'twincityarchivist_stacks': [2, 1, 1, 1, 0, 1], 'tyler-computer-club': [11, 11, 11, 0, 0, 0], 'ualberta_historical_school': [2, 4, 2, 4, 6, 8], 'ualberta_theses': [0, 0, 1, 2, 6, 6], 'uarts': [0, 0, 0, 0, 2, 2], 'ufonewsletters': [0, 0, 17, 26, 13, 13], 'ufrds': [3, 6, 5, 12, 15, 5], 'ukrainian-erotic-pornographic-periodicals': [2, 7, 9, 13, 4, 6], 'ukrainian-studies': [0, 0, 2, 2, 0, 2], 'umarylandbaltimoredigitalarchive': [0, 0, 7, 16, 13, 5], 'umass_amherst_libraries': [0, 1, 9, 13, 34, 16], 'umass_boston': [0, 0, 1, 1, 2, 5], 'uml-shuttle': [0, 0, 0, 0, 0, 3], 'united-nations-microfiche': [0, 0, 0, 0, 32, 0], 'university_maryland_cp': [0, 0, 8, 7, 6, 14], 'university_of_alberta_law': [0, 0, 1, 2, 0, 1], 'university_of_alberta_music': [0, 0, 0, 5, 7, 8], 'university_of_illinois_urbana-champaign': [1, 0, 2, 9, 8, 3], 'university_of_new_hampshire_library': [0, 0, 0, 59, 3, 10], 'universityofmarywashington': [0, 0, 6, 27, 27, 28], 'universityofmemphislibraries': [10, 9, 7, 11, 9, 8], 'universityofnewhaven': [0, 0, 1, 1, 3, 0], 'universityofnorthcarolinawilmington': [6, 5, 5, 7, 9, 8], 'universityofvictorialibrariesthering': [0, 0, 0, 15, 16, 14], 'universityofwyoming': [0, 0, 1, 1, 0, 1], 'univnorthcarolinapembroke': [0, 0, 1, 1, 1, 1], 'uoft-medicaljournal': [0, 0, 0, 0, 4, 0], 'uoftgovpubs': [318, 370, 346, 317, 351, 315], 'us-congress': [2, 2, 0, 6, 0, 1], 'us-fbis': [33, 0, 0, 0, 0, 0], 'us_house_hearings': [0, 0, 2, 10, 16, 39], 'usda-agintheclassroom': [0, 0, 1, 1, 0, 1], 'usda-agriculturalmarketingservice': [1, 0, 6, 12, 13, 12], 'usda-aphis': [0, 0, 2, 2, 1, 1], 'usda-aphis91': [2, 2, 2, 0, 2, 2], 'usda-ars': [0, 0, 11, 9, 1, 5], 'usda-awicnewsletter': [0, 0, 1, 1, 0, 1], 'usda-budexpapp': [0, 0, 1, 1, 0, 1], 'usda-commoditysituationreports': [0, 0, 1, 1, 1, 5], 'usda-cropresearchdivision': [0, 1, 1, 1, 0, 1], 'usda-economicresearchservice': [1, 0, 3, 1, 2, 1], 'usda-extensionservicepub': [0, 0, 1, 1, 0, 2], 'usda-familyeconomicsreviewhighlights': [0, 0, 1, 1, 0, 2], 'usda-fedmilk': [0, 0, 1, 1, 1, 0], 'usda-firecontrolnotes': [1, 1, 1, 1, 0, 0], 'usda-fns': [0, 0, 2, 0, 2, 0], 'usda-foreignagriculturecircularsugar': [1, 1, 1, 1, 0, 2], 'usda-foreignagricultureservice': [0, 0, 1, 1, 0, 4], 'usda-fsis': [2, 1, 3, 2, 0, 3], 'usda-miscellaneouspublication': [0, 1, 0, 1, 1, 2], 'usda-nurseryandseedcatalog': [0, 0, 1, 0, 3, 0], 'usda-pigcropreport': [0, 0, 1, 1, 1, 0], 'usda-ppvo': [0, 0, 1, 1, 1, 0], 'usda-programaid': [0, 0, 3, 0, 0, 0], 'usda-ruralelectrification': [0, 0, 1, 1, 1, 0], 'usda-scstp': [4, 5, 3, 2, 2, 9], 'usda-sysentlab': [0, 0, 1, 1, 0, 1], 'usda-usfsdocumentsandreports': [0, 3, 3, 4, 4, 4], 'usda-usfseasternregion': [2, 2, 2, 4, 2, 8], 'usda-usfsfhphistoricalcollection': [0, 1, 0, 1, 3, 1], 'usda-usfsfpl': [0, 0, 1, 1, 1, 0], 'usda-usfsintermountainregion': [5, 2, 2, 4, 1, 1], 'usda-usfsnorthernregion': [0, 0, 1, 2, 6, 1], 'usda-usfspacificnorthwestregion': [1, 1, 1, 5, 1, 0], 'usda-waterconservationlaboratory': [0, 0, 1, 1, 1, 1], 'usdanationalagriculturallibrary': [9, 23, 22, 27, 24, 11], 'usenix-conference-proceedings': [7, 7, 8, 14, 11, 7], 'usenix-login': [6, 3, 6, 9, 8, 0], 'usgfnews': [0, 0, 0, 6, 6, 0], 'usgovernmentdocuments': [31, 0, 0, 0, 0, 0], 'ushmm': [0, 0, 0, 0, 0, 5], 'usmodernist-dbr': [0, 0, 0, 0, 2, 1], 'usnavybumedhistoryoffice': [2, 0, 0, 2, 44, 14], 'uvicemily': [0, 0, 2, 2, 0, 0], 'vasant-palshikar': [2, 1, 2, 5, 2, 1], 'vector-british-apl-association': [0, 0, 4, 1, 0, 0], 'ventura-mac-appleholics-anonymous': [0, 0, 0, 0, 3, 11], 'verbatim-quarterly': [0, 0, 0, 4, 0, 0], 'vermontcynic': [2, 2, 2, 2, 1, 0], 'vermontlifemagazine': [0, 0, 0, 5, 4, 4], 'vgcemagazine': [7, 0, 0, 0, 0, 0], 'vhf_communications': [0, 0, 0, 4, 4, 4], 'videogames-ugm-magazine': [7, 0, 0, 0, 0, 0], 'videogamesde': [0, 0, 0, 3, 12, 4], 'videomagazinesmisc': [1, 0, 3, 14, 7, 22], 'virginiabeachpubliclibrary': [0, 0, 0, 11, 12, 3], 'virusbulletin': [12, 12, 12, 12, 12, 12], 'vk1-wia-news': [12, 7, 24, 7, 0, 0], 'voa-communications-world': [0, 0, 0, 51, 53, 52], 'voiceoftruthinternational': [0, 0, 0, 4, 0, 0], 'vonter_stacks': [0, 0, 1, 30, 38, 4], 'w5yi_report': [0, 0, 24, 24, 24, 24], 'wacci-newsletter': [0, 0, 4, 0, 0, 0], 'wais': [3, 0, 0, 0, 0, 0], 'wakeforest': [0, 0, 2, 3, 4, 3], 'washingtonapplepi': [6, 6, 6, 6, 6, 6], 'washtenaw-atari-users-group': [0, 1, 1, 1, 0, 0], 'wcftr': [0, 0, 0, 2, 0, 1], 'webbmagazine': [4, 2, 4, 4, 3, 4], 'wellcomejournals': [0, 0, 2, 1, 0, 0], 'wellcomelibrary': [0, 0, 5, 6, 7, 8], 'wellesley_college_library': [0, 0, 0, 1, 1, 1], 'wesleyancollege': [0, 0, 0, 0, 2, 1], 'west-penn-99ers-club': [0, 0, 4, 0, 0, 0], 'westbridgewaterpubliclibrary': [0, 0, 1, 1, 0, 1], 'westchester_u': [0, 0, 0, 0, 2, 2], 'westerncarolinauniversity': [0, 0, 1, 1, 0, 1], 'westernfriend': [0, 0, 0, 0, 10, 11], 'westfieldstateuniversityarchives': [0, 0, 1, 1, 1, 1], 'weymouthpubliclibraries': [0, 0, 1, 1, 1, 1], 'whatelyhistoricalsociety': [0, 0, 1, 1, 0, 1], 'whpk-radio': [0, 0, 0, 1, 1, 3], 'wia_amateur_radio': [12, 12, 12, 12, 12, 12], 'wildlifeconservationsociety': [0, 0, 1, 1, 1, 1], 'williamcarey': [0, 0, 0, 1, 1, 1], 'wilmingtonmemoriallibrary': [0, 0, 3, 52, 52, 52], 'wingateuniversity': [0, 0, 1, 1, 2, 1], 'winnipeg-pc-user-group': [0, 8, 6, 0, 0, 0], 'wired-magazine': [11, 0, 0, 0, 0, 0], 'wisdom-of-guru': [0, 0, 0, 0, 0, 14], 'wiz-magazine-hebrew': [0, 0, 10, 0, 0, 0], 'wmua-radio': [0, 0, 0, 1, 2, 1], 'wneuniversity': [0, 0, 1, 1, 1, 2], 'woburnpubliclibrary': [0, 0, 1, 1, 1, 1], 'worcester-state-university': [0, 0, 1, 0, 1, 1], 'worcesterstateuniversity': [1, 1, 8, 10, 13, 17], 'workbenchmagazine': [0, 0, 3, 3, 0, 1], 'worldof68micros': [2, 1, 4, 0, 0, 0], 'wrestlingmagazinesmisc': [1, 0, 0, 14, 2, 2], 'writingmagazinesmisc': [0, 0, 0, 6, 0, 0], 'wruw-radio': [0, 0, 0, 5, 5, 4], 'wxdu-radio': [0, 0, 0, 2, 1, 0], 'xakep-hacker-mag': [0, 0, 0, 0, 6, 7], 'xtreme-pc-mag-sp': [0, 2, 12, 14, 12, 12], 'xtrempcmagazine': [0, 0, 0, 6, 10, 11], 'yearbooks-miscellaneous': [0, 0, 2, 3, 0, 25], 'zamin-ryot': [0, 0, 21, 0, 0, 17], 'zetamagazine': [4, 5, 2, 1, 6, 3], 'zines_inbox': [105, 96, 104, 144, 103, 90], 'zines_various_socialism': [0, 0, 0, 0, 3, 0]}
"""Detect concentration in real assignments and look beyond known collection IDs."""
from collections import Counter


FAMILIES71 = (
    ('press', '(subject:("Newspapers" OR "College newspapers" OR "Student newspapers" OR "Local history" OR "Community newspapers") OR title:(Gazette OR Tribune OR Herald OR "Daily News" OR "The Times" OR Chronicle OR "Free Press" OR "The Observer" OR "The Journal" OR "The Courier"))'),
    ('serials', '(collection:(magazine_rack OR zines OR newsletters OR periodicals) OR title:(Magazine OR Newsletter OR Fanzine OR Digest OR Quarterly OR Bulletin OR "User Group"))'),
    ('web', '(title:(Internet OR Online OR Digital OR Network OR Software OR Computing OR Macintosh OR Web OR Multimedia OR Telecom) OR subject:("Electronic commerce" OR "Internet marketing" OR "Internet resources" OR "Web sites" OR "Computer networks"))'),
    ('campus', '(title:(Alumni OR Yearbook OR Handbook OR Campus OR "Student Guide" OR "Student Life" OR "Course Catalog" OR "University Calendar") OR subject:("College yearbooks" OR "Student publications" OR "Universities and colleges"))'),
    ('trade', '(title:(Directory OR Guidebook OR "Annual Report" OR "Visitors Guide" OR "Travel Guide" OR "Conference Proceedings" OR "Annual Meeting" OR "Membership List" OR "Trade Show" OR Sourcebook) OR subject:(Directories OR Tourism OR Exhibitions))'),
    ('regional', '(title:(Zeitung OR Wochenblatt OR Nachrichten OR Anzeiger OR Giornale OR Quotidiano OR Diario OR Revista OR Boletin OR Hebdo OR Annuaire OR Magazine) OR subject:("Canadian newspapers" OR "German newspapers" OR "Spanish newspapers" OR "Italian newspapers"))'),
)


def dominant_series(recent):
    """Group by edition count, using only the active consumer's recent tail."""
    counts = Counter(recent)
    size = sum(counts.values())
    if size < 250:
        return None
    name, n = counts.most_common(1)[0]
    return name if n * 4 >= size * 3 else None


def broad_searches():
    # Keep large familiar series on the ordinary schedule. The exploratory
    # lane gets independent terms instead of a filter on past successes.
    other = ' AND NOT collection:(dticarchive OR ericarchive OR eric-microfiche OR arxiv OR pubmedcentral OR ciareadingroom OR biostor)'
    for year in range(2001, 1995, -1):
        for name, expr in FAMILIES71:
            yield f'wide71-{name}{year}', f'year:{year} AND {expr}{other}'


def interleave_series(rows):
    """Visit each series once before its next turn. Preserve order within a series."""
    counts = Counter()
    def occurrence(row):
        key = row[1]
        counts[key] += 1
        return counts[key]
    return sorted(rows, key=occurrence)


def tail71(db,table):
    need(table in ('win64','editions'),'unknown destination')
    return [r[0] for r in db.execute('select series from '+table+' order by seq desc limit 1000')]

def widen71(db,rows,tried):
    # Count work assigned at the destination. Windows may have no demand between
    # polls. It must not bias the scheduler once its heartbeat is stale.
    windows=bool(pulse(db)[0])
    recent=tail71(db,'win64' if windows else 'editions')
    # Two independent broad probes, then a regular turn (including dry-spell
    # recovery). Never retry a failed page outside the normal backoff path.
    if len(rows)>=2 and all((r[0] or '').startswith('wide71-') for r in rows[-2:]):
        return None
    # Use the actual accepted page, not the number of search hits. Retain
    # everything already issued. Never chain exclusions or interpolate free text.
    # An adjacent-year lookup between the original and the residual
    # should not erase the first page. Use its own signed search identity.
    previous=db.execute("select id,topic,url,found,state from searches where topic like 'wide71-%' order by id desc limit 1").fetchone()
    stats=stored(db,'diagnostics69',[])
    if previous and stats and previous[3] and previous[3]>2500 and previous[4]=='ok':
        i,topic,link,_,_=previous
        last=next((r for r in reversed(stats) if r.get('id')==i),{})
        expr=dict(broad_searches()).get(topic)
        if (expr and link==url(CONSTRAINT+expr,1) and last.get('id')==i and last.get('top')
                and last.get('accepted',0)>=250):
            series,count=last['top'][0]
            if valid_series(series) and 4*count>=3*last['accepted']:
                extra=url(CONSTRAINT+expr+' AND NOT collection:"'+series+'"',1)
                if extra not in tried:return topic+'-rest',extra
    if not dominant_series(recent):
        return None
    for name,expr in broad_searches():
        link=url(CONSTRAINT+expr,1)
        if link not in tried:
            return name,link
    return None

"""Rank catalogue follow-ups. No hostname, date, or evidence is generated here."""
from collections import Counter


def reference_rate(samples):
    """Complete tasks only. Drop the best URL credit, but charge all elapsed time."""
    values = list(samples)
    if len(values) < 40:
        return 0.0
    seconds = sum(s for s, _ in values)
    amounts = [u for _, u in values]
    if (not seconds > 0 or any(not (s > 0 and u >= 0) for s, u in values)
            or sum(u > 0 for u in amounts) < 10):
        return 0.0
    return (sum(amounts) - max(amounts)) * .36 / seconds


def follow_yield(history, proposals, tried):
    """Choose among (family, URL, rate, rank, is_next_page) tuples from verified searches."""
    marker = 'yield75-'
    counts = Counter()
    empty = Counter()
    for topic, _, state, _, added in history:
        if (topic or '').startswith(marker):
            family = topic[len(marker):]
            counts[family] += 1
            if state == 'ok' and not added:
                empty[family] += 1
    # Leave at least two other turns between attempts, including failed attempts.
    if (len(history) < 2 or any((r[0] or '').startswith(marker) for r in history[-2:])
            or not any(r[2] == 'ok' and r[4] for r in history[-3:])):
        return None
    def priority(item):
        family, link, rate, rank, continuation = item
        # A known remaining page precedes extrapolation to a different year.
        return (counts[family] + empty[family], not continuation, -rate, rank, link)
    for family, link, rate, rank, continuation in sorted(proposals, key=priority):
        if rate >= 40 and link not in tried:
            return marker + family, link
    return None



REFERENCE75={'directories': ('directories2001', '235ef6bc501e83c93de5a6f1a601e872ad337962614e68151af08ace8eee205b', 52.9197), 'technology': ('technology2001', 'b45f0f79cfcb5094c5f0a7495ff4f0d83f477e529fb156f9e751115feeaa69ea', 40.3476), 'regional': ('regional2001', '2d292424fb69362cbd0423a400dc197f20949f7aeb5dcf13d81da6ce7f37a499', 53.9905), 'refill69-edmonton-independent-news': ('refill69-edmonton-independent-news', 'bb60f3f22ade0ce793b6fb8d827d1d66fcbf77dc33743177dd8986c401dcd330', 137.7516), 'guide74-guide': ('guide74-guide2000', '71b8f20ffd8f437de82a29b59bc6f823c420c192ccf929c07ce81647124b4119', 53.4255)}
def prospects75(db, rows, tried):
    if len(rows)<2 or any((r[0] or '').startswith('yield75-') for r in rows[-2:]):
        return None
    parents={h:(name,link,found,added) for name,link,found,added,h in db.execute(
        "select topic,url,found,added,sha from searches where state='ok' and sha is not null")}
    options=[]
    for family,(expected,digest,rate) in REFERENCE75.items():
        if digest not in parents:continue
        name,link,found,added=parents[digest]
        if name!=expected or not added:continue
        q,page=parse(link)
        match=re.fullmatch(r'year:(199[6-9]|200[01]) AND (.+)',q[len(CONSTRAINT):])
        if not match:continue
        year=int(match[1])
        if found and found>page*2500 and page<1000:
            options.append((family,url(q,page+1),rate,0,True))
        # An exact source-year variant only. Never transfer observations between years.
        for y in range(1996,2002):
            if y==year:continue
            target=url(CONSTRAINT+f'year:{y} AND '+match[2],1)
            options.append((family,target,rate,2*abs(year-y)+int(y<year),False))
    return follow_yield(rows,options,tried)


"""Supplement focused six-year catalog queries once the first guide cycle has run."""
import re
FOCUS76=re.compile(r'\b(?:abroad|directories|directory|summer|vacation|exchange)\b',re.I)
QUERIES76=(
    ('abroad','title:(abroad OR "international education" OR "overseas study" OR "international programs" OR "exchange programs" OR "foreign study" OR "summer schools" OR "academic exchange" OR "summer study")'),
    ('directory','title:(directory OR directories OR "resource book" OR "referral guide" OR "where to turn" OR "guide to services" OR "visitors bureau")'),
    ('summer','title:("summer programs" OR "short term study" OR "summer courses" OR "internship opportunities" OR "vacation guide" OR "student exchange" OR "summer opportunities" OR "summer camp" OR "study programs" OR "summer sessions")'),
)

def programs76(rows,tried,make_url):
    successful={r[0] for r in rows if (r[0] or '').startswith('guide74-') and r[2]=='ok'}
    if len(successful)<6 or any((r[0] or '').startswith('program76-') for r in rows[-3:]):
        return None
    if not any(r[2]=='ok' and r[4] for r in rows[-3:]):
        return None
    for name,expr in QUERIES76:
        link=make_url(expr)
        if link not in tried:return 'program76-'+name,link
    return None

def prioritize76(rows,docs):
    return sorted(rows,key=lambda x:not FOCUS76.search(docs[x[3]]['title']))



"""Promote only verified catalogue continuations. No new source or URL form."""
def merit112(stats):
    # Count failures and all retries as costs. Prior = 80 attempts at 90%
    # success and 0.5 net discovery weight each. Limit timing influence across
    # different network conditions. This value is never used for admission.
    n,ok,positive,units,ms=stats
    if not (n>=80 and n>=ok>=positive>=16 and ok*100>=89*n and positive*10>=3*n
            and units>=6000*n and ms>0):
        return 0.
    success=(ok+72)/(n+80)
    value=(units/10000+40)/(n+80)
    duration=max(12.,min(24.,ms/n/1000))
    return success**3*value**.65*(16/duration)**.22

def stable112(sample):
    overall,early,late=sample
    # Both disjoint halves must still have recurring positive receipts.
    if any(n<40 or pos*5<n or weight<4000*n or done*5<4*n
           for n,done,pos,weight,_ in (early,late)):
        return 0.
    return merit112(overall)

def select112(parents,receipts,tried,parse,url):
    best=None
    for name,link,found,added,digest in parents:
        if digest not in receipts or not added or added<100:continue
        merit=stable112(receipts[digest])
        if not merit:continue
        q,p=parse(link)
        left=found-p*2500
        if p>=1000 or left<100:continue
        nxt=url(q,p+1)
        if nxt in tried:continue
        # The regular scheduler can still use shorter and sparser pages.
        key=(-merit*(.8+.2*min(1,left/1000))*(.8+.2*min(1,added/1000)),nxt)
        if best is None or key<best[0]:best=(key,('gain112-'+digest[:12],nxt))
    return best[1] if best else None

def gain112(db,rows,tried,receipts,parse,url):
    # Reserve at least two ordinary turns, including normal recovery.
    if len(rows)<2 or any(r[2]!='ok' or (r[0] or '').startswith('gain112-') for r in rows[-2:]):
        return None
    # Back off after an unproductive probe. No extra tick is added.
    if any((r[0] or '').startswith('gain112-') and (r[2]!='ok' or (r[4] or 0)<100)
           for r in rows[-6:]):return None
    # Leave failed continuations to ordinary retry handling, even past cooldown.
    blocked=tried.union(r[1] for r in rows if r[2]!='ok')
    parents=db.execute("select topic,url,found,added,sha from searches where state='ok' and sha is not null")
    return select112(parents,receipts,blocked,parse,url)


REFERENCE112={'2a84e190de0c83ad82e14bb711fac8c75c3e134ba3ceeb7572ac9ddd4ee7c4a3': [[1820, 1649, 655, 11710308, 40336875], [910, 829, 271, 5095885, 20051453], [910, 820, 384, 6461454, 20285422]], '6156b743144bb9c9cdf2b169b8a451fe47c87bb68a6cf18f3e3f79f3249ad9df': [[1772, 1605, 826, 11370174, 37717391], [886, 793, 334, 6694388, 18176492], [886, 812, 492, 4475786, 19540899]], '6409d4fe50dddaef146a582f30b1d5a9b501f06d9977b199d3620995b54c6d53': [[1126, 1025, 412, 8996938, 12632806], [563, 515, 193, 3979317, 6024063], [563, 510, 219, 4817621, 6608743]], '80ec58730e697b04e07869aa3c3fb3d1825baba0c774dd1e9330ad3091698efd': [[596, 552, 387, 4485998, 6832584], [298, 276, 144, 2919218, 3110642], [298, 276, 243, 1496747, 3721942]], '8ce4424b98376864be89cd42aeb56db9c9f46e68a068e9b4e45d1ba3066ac425': [[906, 811, 395, 9175354, 10132524], [453, 427, 229, 5354787, 5259587], [453, 384, 166, 3622520, 4872937]], 'b3ef589b97d82a668eb36fb661b8435d15f9993ea345384c58704df6ea5508bc': [[156, 143, 68, 1197971, 2615439], [78, 72, 39, 576280, 1214187], [78, 71, 29, 544605, 1401252]], 'bee9fde4687a5985f05d95c88d5815132c6547e3ec535cf7e3ca1a643a7de691': [[564, 506, 254, 6956097, 6962329], [282, 253, 147, 3867217, 3090035], [282, 253, 107, 2888880, 3872294]], 'e0bcf1abb967c992298d85fd18d0045a61817c0b03e0fc12ff10512c159e95d8': [[681, 641, 396, 9215993, 14302213], [340, 323, 172, 3700412, 7264043], [341, 318, 224, 5366496, 7038170]], 'e4c38a7da0eee7d446a2edee451423d8b21d99965e49ea76355df67f7a727507': [[740, 677, 448, 8038083, 15869409], [370, 335, 235, 4791434, 8241946], [370, 342, 213, 3071287, 7627463]], 'f95a6f127809f87d904a1c2b479bbe83ca9e7112b8b6cfdf0e1fef385744cd30': [[1964, 1786, 865, 22005530, 28816862], [982, 887, 422, 11415761, 14282346], [982, 899, 443, 10389769, 14534516]]}

def choose69(db,seed,scores,live,hints,stock):
    rows=db.execute('select topic,url,state,at,added from searches order by id').fetchall()
    attempts=Counter()
    tried=set()
    history=[]
    last=-100
    near=-100
    for i,(topic,link,state,at,added) in enumerate(rows):
        if state=='ok':tried.add(link)
        else:
            attempts[link]+=1
            if at>now()-min(86400,900*2**min(7,attempts[link]-1)):tried.add(link)
        if topic and topic.startswith('refill69-'):
            history.append((topic[9:],added or 0))
            last=i
        if topic and topic.startswith('explore69-'):near=i
    picked112=gain112(db,rows,tried,REFERENCE112,parse,url)
    if picked112:return picked112
    new106=proposed106(rows,tried)
    if new106:return new106
    # Two early independent gap probes. Thereafter give the regular scheduler
    # two turns between probes, including a chance for new topic families.
    # Group all six years of a newly successful series into one query.
    # Eligibility requires signed feedback and an earlier wide-page assignment.
    if rows and not (rows[-1][0] or '').startswith('adjacent71-'):
        for name,years,ready in valid_hints(hints)[:4]:
            if ready>=30 or stock.get(name,0)>=30 or not valid_series(name):continue
            if not db.execute('''select 1 from searches q join win64 w on q.sha=w.query_sha256
                    where q.topic like 'wide71-%' and q.state='ok' and w.series=? limit 1''',(name,)).fetchone():continue
            linked=url(CONSTRAINT+'collection:"'+name+'"',1)
            if linked not in tried:return 'adjacent71-'+name,linked
    focused=programs76(rows,tried,lambda expr:url(CONSTRAINT+expr,1))
    if focused:return focused
    # Start after a recorded page, respecting cold-start and dry-spell recovery.
    if stored(db,'diagnostics69',[]) and any(r[4] for r in rows[-3:] if r[2]=='ok'):
        preferred=guide_page(rows,tried,lambda expr:url(CONSTRAINT+expr,1))
        if preferred:return preferred
    measured=prospects75(db,rows,tried)
    if measured:return measured
    alternative=widen71(db,rows,tried)
    if alternative:return alternative
    # The caller already checked demand. Two empty first pages, including
    # a discovery probe, earn ONE recovery turn. A continuation is page >1
    # and cannot trigger recovery again on the next tick.
    if (len(rows)>=2 and any((r[0] or '').startswith(('refill69-','explore69-','wide71-')) for r in rows[-2:])
            and all(r[2]=='ok' and r[4]==0 and parse(r[1])[1]==1 for r in rows[-2:])):
        recovery=next_page(db,seed,scores,recover=True)
        if recovery:return recovery
    if len(history)<2 or len(rows)-last>=3:
        assigned={}
        for table in ('editions','win64'):
            for k,y,n in db.execute('select series,year,count(*) from '+table+' group by series,year'):
                assigned[k,y]=assigned.get((k,y),0)+n
        choices=source_choices(hints,live,stock,history)
        for name,year in order_targets(choices,HISTORICAL69,assigned):
            if not valid_series(name):continue
            link=url(CONSTRAINT+f'year:{year} AND collection:"{name}"',1)
            if link not in tried:
                return 'refill69-'+name,link
    if len(rows)-near>=8:
        families=[
            ('media', 'title:("media kit" OR "advertising rates" OR "market guide" OR "trade directory" OR "exhibitor guide" OR "resource directory" OR "internet guide")'),
            ('society','title:("chapter newsletter" OR "club newsletter" OR "amateur radio" OR "computer club" OR "user group" OR "association newsletter")'),
            ('business','title:("industry guide" OR "member directory" OR "membership directory" OR "business directory" OR "chamber of commerce" OR "conference program")'),
            ('press','subject:("Italian newspapers" OR "Spanish newspapers" OR "Student publications" OR "Local newspapers" OR "Electronic commerce")')]
        for y in YEARS69:
            for title,expr in families:
                link=url(CONSTRAINT+f'year:{y} AND '+expr,1)
                if link not in tried:return 'explore69-'+title+str(y),link
    return next_page(db,seed,scores)

def soft87(data):
    # A historical OCR body can itself quote a rate-limit message.
    # Only accept a short service document, never arbitrary text in a book.
    x=bytes(data[:4096]).lstrip().lower()
    if not x.startswith((b'<!doctype html',b'<html',b'<head',b'{"error"',b'{"message"',b'too many requests',b'rate limit exceeded')):return False
    return any(t in x for t in (b'rate limit',b'too many requests',b'try again later',b'temporarily unavailable',b'slow down',b'captcha',b'checking your browser',b'access denied',b'unusual traffic',b'please wait a few minutes'))

def signal87(headers):
    return (headers.get('Retry-After') is not None or
            any(str(headers.get(k,'')).strip()=='0' for k in ('X-RateLimit-Remaining','RateLimit-Remaining')))

def next_search87(past,urgent):
    if not past:return 0
    import statistics
    at,state,elapsed=past[0]
    latency=[min(60,max(.1,float(t))) for _,s,t in past if s=='ok' and t]
    base=statistics.median(latency) if latency else 1.
    streak=0
    for _,s,_ in past:
        if (s=='ok')!=(state=='ok'):break
        streak+=1
    if state!='ok':
        # Errors on the catalogue endpoint apply to the entire endpoint.
        return at+(elapsed or 0)+min(3600,max(30,base*4)*2**min(streak,7))
    slow=len(latency)>=5 and min(latency[:2])>2*statistics.median(latency[2:])
    if slow:return at+(elapsed or 0)+max(latency[:2])*4
    # Re-evaluate from the demand heartbeat on every timer tick.
    return at+(elapsed or 0)+base*(1 if urgent else 4)/(1+streak)

def step(db):
    n=available(db)
    need(n>=0,'queue mismatch')
    if not allow():return dict(state='paused',available=n)
    # Low/high water marks avoid additional network calls while the fleet is well supplied.
    active=stored(db,'filling',False)
    fill=n<4800 if active else n<2500
    if active!=fill:
        with db:save(db,'filling',fill)
    want,series=pulse(db)
    hints=hints69(db)
    if not fill and not want:
        # When Windows is offline, fill only the remaining cloud headroom.
        # A priority gap may trigger the search before the global low watermark.
        previous=stored(db,'recent',{})
        recent=previous.get('data',{}) if 0<=now()-previous.get('at',0)<86400 else {}
        if n>=4800 or not (hints or recent):return dict(state='stocked',available=n)
        stock=stock69(db)
        if not any(valid_series(k) for k,y in source_choices(hints,recent,stock,())):
            return dict(state='stocked',available=n)
        fill=True
    if db.execute('SELECT 1 FROM shelf64 LIMIT 1').fetchone():
        with db:
            db.execute('BEGIN IMMEDIATE')
            result=route(db,n)
        return dict(state='distributed',available=n+result['added'],**result)
    past=db.execute('select at,state,elapsed from searches order by id desc limit 16').fetchall()
    due87=next_search87(past, bool(want) or n<2500)
    if now()<due87:
        return dict(state='cooldown',available=n,remaining=round(due87-now(),2))
    import feedback61
    live=feedback61.collect()
    if live:
        with db:save(db,'recent',dict(at=now(),data=live))
    previous=stored(db,'recent',{})
    if now()-previous.get('at',0)<86400:live=previous['data']
    seed=json.loads((P/'seed.json').read_bytes())
    scores=ranking(seed['history'],live)
    peak=max(scores.values(),default=1)
    for rank,k in enumerate(series):
        scores[k]=scores.get(k,0)+peak*(64-rank)/128
    choice=choose69(db,seed,scores,live,hints,stock69(db))
    if not choice:return dict(state='exhausted',available=n)
    topic,link=choice
    print(json.dumps(dict(state='waiting',available=n,topic=topic,page=parse(link)[1],feedback=len(live))),flush=True)
    result=request(db,topic,link,windows_only=not fill)
    if isinstance(result,dict):return result
    i,raw,start=result
    try:receipt=publish(db,i,link,raw,start,seed,scores,n)
    except Exception as e:
        with db:db.execute('UPDATE searches SET state=? WHERE id=?',(type(e).__name__,i))
        raise
    return dict(state='published',available=available(db),topic=topic,feedback=len(live),preferences=len(hints),**receipt)
def main():
    import fcntl
    os.umask(0o077)
    need(P==Path('@EDGE_ROOT@/fleet56/autosupply61'),'wrong root')
    need(P.stat().st_uid==os.getuid()and not P.stat().st_mode&0o022,'directory')
    with (P/'source.lock').open('a+b')as fd:
        try:fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:return
        with closing(create())as db:
            data=step(db)
        data['at']=now()
        out=json.dumps(data,sort_keys=True)
        print(out,flush=True)
        tmp=P/'latest.tmp'
        tmp.write_text(out+'\n')
        tmp.replace(P/'latest.json')
if __name__=='__main__':main()
