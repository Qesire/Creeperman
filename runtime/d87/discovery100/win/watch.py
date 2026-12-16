from pathlib import Path
import sys,time,json
p=Path("G:/Creeperman/work/periodical-collector-20261212/discovery")
out=Path(__file__).with_name('windows.jsonl')
end=time.monotonic()+float(sys.argv[1])
last=None
with out.open('a') as f:
 while time.monotonic()<end:
    try:
        x=json.loads((p/'capacity.json').read_bytes());v=x['policy61'];key=x['worker'],x['at'],x['attempts']
        if key!=last:
            f.write(json.dumps({**{k:x[k] for k in ('at','attempts','worker','capacity','supply_wait')},**v})+'\n');f.flush();last=key
    except (KeyError,OSError,ValueError):pass
    time.sleep(.5)
