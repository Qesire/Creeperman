"""One host-year, two distinct source times. Never use retrieval or import times."""
import calendar,datetime as dt,re,ast
from functools import lru_cache
MONTHS={s.casefold():i for m in (calendar.month_name,calendar.month_abbr) for i,s in enumerate(m) if i}

@lru_cache(maxsize=16384)
def parse(year,text):
    if not 1996<=year<=2001 or not text or len(text)>96:return None
    if re.fullmatch(r'\d{14}',text):
        text=f'{text[:4]}-{text[4:6]}-{text[6:8]}T{text[8:10]}:{text[10:12]}:{text[12:]}+00:00'
    m=re.fullmatch(r'([a-zA-Z]+)\s+(\d{4})',text)
    if m and m[1].lower() in MONTHS:text=f'{m[2]}-{MONTHS[m[1].lower()]:02d}'
    try:
        if re.fullmatch(r'\d{4}-Q[1-4]',text):
            q=int(text[-1])
            a=dt.datetime(int(text[:4]),3*q-2,1)
            b=dt.datetime(a.year+(q==4),3*q%12+1,1)
        elif re.fullmatch(r'\d{4}-\d{2}',text):
            a=dt.datetime.fromisoformat(text+'-01');b=a+dt.timedelta(days=calendar.monthrange(a.year,a.month)[1])
        elif re.fullmatch(r'\d{4}-\d{2}-\d{2}',text):
            a=dt.datetime.fromisoformat(text);b=a+dt.timedelta(days=1)
        elif re.fullmatch(r'\d{4}-\d\d-\d\d[T ]\d\d:\d\d(?::\d\d(?:\.\d{1,6})?)?(?:Z|[+-]\d\d:?\d\d)?',text):
            a=dt.datetime.fromisoformat(text.replace('Z','+00:00'))
            if a.tzinfo:a=a.astimezone(dt.timezone.utc).replace(tzinfo=None)
            b=a+(dt.timedelta(seconds=60) if len(text)<17 or text[16]!=':' else dt.timedelta(microseconds=1))
        else:return None
    except ValueError:return None
    if a.year!=year:return None
    return a,b

def stamp(row):
    for field in ('capture_timestamp','field_date','stamp'):
        v=row.get(field)
        if not v:continue
        if isinstance(v,str) and v.startswith('[') and len(v)<=120:
            try:v=ast.literal_eval(v)
            except (ValueError,SyntaxError):continue
        if isinstance(v,(tuple,list)):
            if not v or any(z!=v[0]for z in v):continue
            v=v[0]
        interval=parse(row['year'],str(v).strip())
        if interval:return interval

def distinct(times):
    # A month and a day within it may refer to exactly the same event.
    return len(times)>1 and min(t[1] for t in times)<=max(t[0] for t in times)
