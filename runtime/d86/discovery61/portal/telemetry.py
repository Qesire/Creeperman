"""Read the published ledger and fleet in one read-only SSH session."""
import json, subprocess, sys, time, os, math
from datetime import datetime
from decimal import Decimal
from pathlib import Path
import controller as api
if str(api.G/'src') not in sys.path:
    sys.path.insert(0,str(api.G/'src'))

P = Path(__file__).resolve().parent
CACHE = api.S/'portal-dashboard.json'
TARGET = Decimal('764304.464446')
DAILY = Decimal('300000')
INTERVAL = 180
MAX_AGE = 1200
SAMPLE_AGE = 2 * INTERVAL


def read_azure(script):
    # Explorer doesn't inherit the development shell's PowerShell 7 runtime.
    # Use the same private endpoint and known_hosts alias as cloud-stream.ps1.
    ssh = Path(os.environ['SystemRoot'])/'System32/OpenSSH/ssh.exe'
    cmd = [str(ssh), '-T', '-i', os.environ['CREEPERMAN_SSH_IDENTITY'],
           '-o', 'HostKeyAlias='+os.environ['CREEPERMAN_SSH_ALIAS'], '-o', 'StrictHostKeyChecking=yes',
           '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=12',
           '-o', 'ServerAliveInterval=8', '-o', 'ServerAliveCountMax=3',
           os.environ['CREEPERMAN_SSH_DESTINATION'], 'bash -s']
    body = script.replace(b'\r\n', b'\n').rstrip(b'\n') + b'\n'
    return subprocess.run(cmd, input=body, capture_output=True, timeout=110,
                          creationflags=subprocess.CREATE_NO_WINDOW, check=True).stdout.decode('utf-8-sig')


def error_message(exc):
    if isinstance(exc, FileNotFoundError):return '缺少 OpenSSH 或读取脚本'
    if isinstance(exc, subprocess.TimeoutExpired):return '云端读取超时'
    if isinstance(exc, subprocess.CalledProcessError):
        return 'SSH 连接失败' if exc.returncode == 255 else '云端查询失败'
    if isinstance(exc, OSError):return '本地读写失败'
    return '快照校验失败'


def stamp(report):
    return int(datetime.fromisoformat(report['through']).timestamp())


def check_report(r):
    if (r.get('scope')!='discovery only' or r.get('submission_ready') is not False
            or r.get('qualified_eed') is not None or r.get('baseline')!='merge261121-3'
            or r.get('version')!='filename-exclusion-2' or stamp(r)>time.time()+60):
        raise ValueError('unexpected report')
    a=r['active']
    for name in ('all','today','hour','rolling24h'):
        point=a[name]
        if not (type(point['keys']) is int and 0<=point['keys']<=a['all']['keys']
                and 0<=Decimal(point['weight'])<=Decimal(a['all']['weight'])<Decimal('1e10')):
            raise ValueError('report range')
    for k,field in enumerate(('keys','weight')):
        if sum(Decimal(v[k])for v in r['yearly'].values())!=Decimal(a['all'][field]):
            raise ValueError('annual mismatch')
    if not set(r['yearly'])<={str(y)for y in range(1996,2002)}:
        raise ValueError('year range')
    return r


def parse(raw):
    import active_report
    report=check_report(active_report.validate(raw))
    fleet,=[json.loads(l[8:]) for l in raw.splitlines() if l.startswith('METRICS ')]
    verify(report,fleet)
    return dict(report=report,fleet=fleet)


def verify(report,fleet):
    if not isinstance(fleet,dict):raise ValueError('fleet')
    if 'bars' in fleet:
        bars=fleet['bars']
        valid=(fleet.get('snapshot')==report['snapshot'] and fleet.get('through')==stamp(report)
               and isinstance(bars,list) and len(bars)==24
               and all(isinstance(b,list) and len(b)==2 and all(type(x)is int and x>=0 for x in b) for b in bars))
        for cells,key in ((bars,'rolling24h'),(bars[-1:] if isinstance(bars,list) else [],'hour')):
            v=report['active'][key]
            valid=valid and sum(x[0] for x in cells)==v['keys'] and sum(x[1] for x in cells)==Decimal(v['weight'])*10000
        if not valid:fleet.pop('bars',None)
    for n in ('available','deferred','at'):
        if n in fleet and (type(fleet[n]) is not int or fleet[n]<0):fleet.pop(n)
    def numbers(row,count):
        return isinstance(row,list) and len(row)==count and all(type(x) is int and 0<=x<10**11 for x in row)
    if not isinstance(fleet.get('nodes'),dict) or not all(numbers(row,4) for row in fleet['nodes'].values()):
        fleet.pop('nodes',None)
    if 'searches' in fleet and (not isinstance(fleet['searches'],list) or not all(
            isinstance(x,list) and len(x)==6 and numbers([x[0],x[2]],2) and isinstance(x[1],str)
            and isinstance(x[3],str) and all(y is None or (type(y)is int and y>=0)for y in x[4:])
            for x in fleet['searches'])):fleet.pop('searches')
    v=fleet.get('ingress')
    if not(isinstance(v,list) and len(v)==3 and numbers(v[:2],2) and type(v[2]) in (int,float) and math.isfinite(v[2])):
        fleet.pop('ingress',None)


def cached():
    results=[]
    for p in (CACHE,api.W/'discovery6/ledger/active.json'):
        try:
            obj=json.loads(p.read_bytes())
            if p!=CACHE:obj=dict(report=obj,fleet={})
            check_report(obj['report'])
            verify(obj['report'],obj['fleet'])
            results.append(obj)
        except (OSError,KeyError,AttributeError,TypeError,ValueError,ArithmeticError,OverflowError):pass
    return max(results,key=lambda d:stamp(d['report']),default={})


def refresh():
    import active_report
    base=active_report.R/'read_active.sh'
    data=parse(read_azure(base.read_bytes()+b'\n'+(P/'metrics.sh').read_bytes()))
    prior=cached()
    if prior and stamp(prior['report'])>stamp(data['report']):raise ValueError('older ledger')
    tmp=CACHE.with_suffix('.tmp')
    tmp.write_text(json.dumps(data,ensure_ascii=False),encoding='utf8')
    os.replace(tmp,CACHE)
    return data

