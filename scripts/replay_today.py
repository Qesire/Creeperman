"""Fast, offline replay of a confirmed first-seen cohort. Evidence only."""
from pathlib import Path
import csv,hashlib,gzip,json,sys,re
from decimal import Decimal
from collections import Counter
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'))
from creeperman.recall_replay import category,replay_groups

w=Path(sys.argv[1]).resolve()
base=w/'guardrail/cross'
out=base/'today'
out.mkdir(exist_ok=True)
ledger=w/'discovery6/ledger'
summary=json.loads((ledger/'summary.json').read_bytes())
pool=json.loads((base/'summary.json').read_bytes())
assert summary['snapshot']==pool['snapshot'] and summary['annual_overlap']==0
def load(p):return map(json.loads,p.open('rb'))
def key(r):return (r['year'],r['hostname'])
prior={key(r) for r in load(w/'submit/batch/evidence/annual.jsonl')}
legacy={key(r) for r in load(w/'submit/batch/inputs/locators.jsonl')}
from creeperman.recall_day import FirstReceipts
day=FirstReceipts(summary)
weights={}
with (ledger/'all.csv').open(encoding='utf-8-sig',newline='') as f:
    for r in csv.reader(f):
        if not r[0].isdigit():continue
        k=int(r[0]),r[1]
        if k not in legacy and day.select(r):weights[k]=Decimal(r[2])
assert day.verify()==len(weights)
if not day.proof:assert len(weights)+len(legacy)==summary['all_keys']
assert sum(weights.values())==Decimal(summary['first_seen_today'])
assert hashlib.sha256((base/'evidence.jsonl.gz').read_bytes()).hexdigest()==pool['sha256']['evidence.jsonl.gz']
seen={}
stats=Counter()
cross=[]
def collect(r,mode,source,notes):
    k=key(r)
    if k not in weights or k in seen:return
    if len({x['source'] for x in source})<2 or len({x['sha256'] for x in source})<2:raise ValueError(k)
    if not all((x['year'],x['hostname'])==k and x['locator'] for x in source):raise ValueError(k)
    seen[k]=dict(year=k[0],hostname=k[1],method=mode,old=k in prior,weight=str(weights[k]),sources=source,notes=notes)

for r in map(json.loads,gzip.open(base/'evidence.jsonl.gz')):
    k=key(r)
    if k not in weights:continue
    stats['multiple']+=1
    if r['urls']:stats['with_url']+=1
    evidence=[e['best'] for e in r['evidence']]
    kinds={category(e) for e in evidence}-{'unknown'}
    if len(kinds)>1:
        stats['cross']+=1
        if r['urls']:stats['cross_url']+=1
        cross.append([*k,'+'.join(sorted(kinds)),r['artifacts'],' | '.join(r['urls']),r['reason']])
    pairs=replay_groups(r)
    if pairs:
        x=pairs[0]
        mode={'literal':'网址逐字相同','default_port_or_root':'仅默认端口或根斜杠不同'}[x['match']]
        notes=' | '.join(x['channels'])
        if 'announcement' in x['channels']:notes+='。公告与软件目录可能来自同一发布者。'
        if 'capture' in x['channels']:notes+='。2001 年 4、6、8 月均有 HTML 200，三次摘要一致。' if k==(2001,'www.dritteweltladen.de') else ''
        collect(r,mode,x['evidence'],notes)
    elif r['direct_200'] and 'collection_list' in kinds:
        collect(r,'200 捕获与专题清单同主机',evidence,'根地址为 text/plain。清单与捕获可能来自相同馆藏。')
    elif {'software','announcement'}<=kinds:
        collect(r,'公告与目录同主机，路径不同',[next(e for e in evidence if category(e)==kind) for kind in ('announcement','software')],'公告给出首页，软件目录给出下载文件，二者可能来自同一发布者。')
    elif 'collection_list' in kinds and 'capture' in kinds:
        stats['redirect_and_list']+=1
        collect(r,'重定向与清单同主机',evidence,'重定向单列，未合入重点组。')
    elif 'capture' in kinds:stats['capture_other']+=1

def table(name,head,rows):
    with (out/name).open('w',encoding='utf-8-sig',newline='') as f:
        writer=csv.writer(f)
        writer.writerow(head)
        writer.writerows(rows)

table('all_cross.csv',['年份','精确主机','材料类别','材料组数','原文网址','既有标记'],sorted(cross,key=lambda x:(not x[4],x[0],x[1])))
focus=sorted([r for r in seen.values() if not r['method'].startswith('重定向')],key=lambda r:(r['old'],not any(category(e)=='capture' for e in r['sources']),r['hostname']))
table('shortlist.csv',['年份','完整主机名','核对结果','此前638中','条件权重','网址一','网址二','材料一','日期一','原件位置一','材料二','日期二','原件位置二','解释'],
      ([r['year'],r['hostname'],r['method'],'已列' if r['old'] else '未列',r['weight'],
        *[a['url'] for a in r['sources'][:2]],
        *[x for a in r['sources'][:2] for x in (a['source'],a.get('field_date') or a.get('capture_timestamp',''),a['locator'])],r['notes']] for r in focus))
(out/'evidence.jsonl').write_bytes(b''.join((json.dumps(r,ensure_ascii=False)+'\n').encode() for r in seen.values()))
secondary=[r for r in load(base/'replay-archive/pairs.jsonl') if key(r) in weights and r['flags']['same_url_distinct_digest_clean_html']]
for r in secondary:
    a,b=r['primary'],r['alternate']
    assert a['literal_url']==b['literal_url'] and a['timestamp'][:8]!=b['timestamp'][:8] and a['digest']!=b['digest']
    assert all(e['status']=='200' and e['mime']=='text/html' and e['timestamp'][:4]==str(r['year']) for e in (a,b))
table('repeat_capture.csv',['年份','完整主机','原网址','日期数','200 数','捕获一','捕获二','摘要一','摘要二','来源','原件位置一','原件位置二','是否在旧提议'],
      ([r['year'],r['hostname'],r['primary']['literal_url'],r['days'],r['captures_200'],r['primary']['timestamp'],r['alternate']['timestamp'],
        r['primary']['digest'],r['alternate']['digest'],r['primary']['source_url'],r['primary']['locator'],r['alternate']['locator'],int(key(r) in prior)] for r in secondary))
def mass(rows):return str(sum((weights[key(r)] for r in rows),Decimal(0)))
result=dict(snapshot=pool['version'],beijing_day=(day.proof or {}).get('day'),today=len(weights),stats=dict(stats),focus=len(focus),prior=sum(r['old'] for r in focus),
            focus_weight=mass(focus),outside_prior_weight=mass([r for r in focus if not r['old']]),
            repeat_html=len(secondary),repeat_weight=mass(secondary),archive_overlap=len(set(map(key,focus))&set(map(key,secondary))),
            additional_eed_from_replay=0,official_annual_increment=None)
(out/'summary.json').write_text(json.dumps(result,indent=2),encoding='utf8')
print(result)
print([r['hostname'] for r in focus])
