"""Compare recent successful editions per occupied second on both senders."""
import json as json114
import math as math114

def resources114(root):
    import shutil
    from pathlib import Path
    def psi(kind):
        try:
            return round(float(Path('/proc/pressure',kind).read_text().splitlines()[0].split('avg60=')[1].split()[0]),2)
        except (OSError,ValueError,IndexError):return None
    try:
        mem=int(next(s.split()[1] for s in Path('/proc/meminfo').read_text().splitlines() if s.startswith('MemAvailable:')))//1024
        disk=shutil.disk_usage(root).free//1048576
    except (ValueError,StopIteration,OSError):return {}
    return dict(mem=mem,disk=disk,cpu=psi('cpu'),io=psi('io'),memory=psi('memory'))

def factor114(info):
    if not isinstance(info,dict):return .75
    def pressure(k,default):
        x=info.get(k)
        return x if type(x) in (float,int) and 0<=x<=100 else default
    free=info.get('mem')
    disk=info.get('disk')
    if type(free)is not int or type(disk)is not int:return .75
    # The live resource checks and all existing stops still decide permission.
    if free<166 or disk<4096:return 0.
    memory=min(1.,math114.sqrt((free-165)/100))
    storage=min(1.,math114.sqrt((disk-4095)/32))
    stalls=(.18*pressure('cpu',20)+.22*pressure('io',20)+.55*pressure('memory',10))/100
    return round(min(memory,storage)*(1-stalls),4)

def profile114(rows,now):
    costs=good=attempts=timeouts=useful=units=0.
    weight=1.
    last=None
    for at,x in rows:
        if not 0<=now-at<=1800 or x.get('state')!='complete':continue
        p=x['pipeline85']
        r=x['result']
        n=r.get('attempted') or 0
        if n<1 or not 0<=r.get('success',-1)<=n:continue
        if last is None:last=(at,x)
        elapsed=max(1,p['released']-p['granted'])
        costs+=weight*elapsed
        attempts+=weight*n
        good+=weight*r['success']
        timeouts+=weight*x['transport']['adaptive53'].get('timeout_count',0)
        useful+=weight*min(n,r.get('urls',0) or 0)
        units+=weight
        weight*=.72
    if not attempts:return None
    cadence=costs/attempts
    # Keep literal URL yield a small tie-breaker. No additive credit to EED.
    rate=good/costs
    reliability=good/(attempts+timeouts)
    return dict(yield_ratio=useful/attempts,cadence=cadence,rate=rate,health=reliability,latest=last[0],
                factor=factor114(last[1].get('resources114',{})))

def decide114(history,node,now,current):
    own=profile114(history.get(node,()),now)
    if not own:return dict(tasks=1,reason='probe')
    other='aws61-a' if node=='az56-a' else 'az56-a'
    peer=profile114(history.get(other,()),now)
    capacity=factor114(current)
    speed=own['rate']*capacity*(1+.10*own['yield_ratio'])
    relative=1.
    if peer and 0<=now-peer['latest']<=360:
        rival=peer['rate']*peer['factor']*(1+.10*peer['yield_ratio'])
        if rival>speed:relative=math114.sqrt(speed/rival)
    # Forecast the amount that fits the actual 90 s worker round, reserving
    # time for its last transfer. Slow peers keep a time share to re-measure.
    usable=max(0.,90.-own['cadence'])*capacity*own['health']*relative
    quota=max(1,int(usable/own['cadence']))
    return dict(tasks=quota,reason='adaptive',seconds=round(usable,2),
                factor=capacity,relative=round(relative,3),seconds_per_item=round(own['cadence'],3),
                success_per_min=round(60*own['rate'],3),peer_per_min=round(60*peer['rate'],3) if peer else None)

def plan114(db,node,now,current):
    history={}
    for name,at,raw in db.execute('select node,at,report from rounds order by rowid desc limit 24'):
        history.setdefault(name,[]).append((at,json114.loads(raw)))
    return decide114(history,node,now,current)
