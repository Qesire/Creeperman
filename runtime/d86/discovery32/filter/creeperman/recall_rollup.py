"""Transactional time buckets for the derived evidence index, never the raw inbox."""
from decimal import Decimal


# (bucket, date column, predicate); a NULL first means no usable material.
# Annual and old-hint totals are split out so the moving windows do not
# need to read a bucket per year. All weights are integer ten-thousandths.
ACTIVE = 'first IS NOT NULL AND shape=0 AND units>=0'
GROUPS = (
    ("'raw'", 'raw', '1'),
    ("'file_only'", 'raw', 'first IS NULL'),
    ("'file_free'", 'first', 'first IS NOT NULL'),
    ("'rescued'", 'first', 'bad>0 AND first IS NOT NULL'),
    ("'active'", 'first', ACTIVE),
    ("'legacy'", '0', ACTIVE+' AND good>0 AND good=soft'),
    ("'y'||y", '0', ACTIVE),
)
SERIES = ('raw','file_only','file_free','rescued','active')
TABLE = """CREATE TABLE ledger_buckets(
    kind TEXT NOT NULL,at INTEGER NOT NULL,n INTEGER NOT NULL,u INTEGER NOT NULL,
    PRIMARY KEY(kind,at)) WITHOUT ROWID"""
MERGE = """ ON CONFLICT(kind,at) DO UPDATE SET n=n+excluded.n,u=u+excluded.u"""


def _contribution(table, side):
    sign = '-' if side=='OLD' else ''
    if table=='rejected':
        return (f"INSERT INTO ledger_buckets VALUES('r/'||{side}.reason,0,{sign}1,0)"
                +MERGE+';')
    # A one-row projection keeps the exact same expressions as the seed.
    cols = ','.join(f'{side}.{c} AS {c}' for c in
                    ('raw','first','units','shape','bad','good','soft','y'))
    return '\n'.join(
        f'INSERT INTO ledger_buckets SELECT {kind},{clock},{sign}1,{sign}max(0,units) '
        f'FROM (SELECT {cols}) WHERE {side}.known=0 AND {where}'+MERGE+';'
        for kind,clock,where in GROUPS)


def _schema():
    result={'ledger_buckets':TABLE}
    for table in ('seen','rejected'):
        for operation in ('INSERT','UPDATE','DELETE'):
            sides=[]
            if operation!='INSERT':sides.append('OLD')
            if operation!='DELETE':sides.append('NEW')
            when=''
            if table=='seen':
                when=' WHEN '+' OR '.join(f'{side}.known=0' for side in sides)
            name=f'ledger_bucket_{table}_{operation.lower()}'
            body='\n'.join(_contribution(table,s) for s in sides)
            result[name]=f'CREATE TRIGGER {name} AFTER {operation} ON {table}{when} BEGIN\n{body}\nEND'
    return result


SCHEMA=_schema()


def _money(value):
    return format(Decimal(value)/10000,'.4f')


def _point(n=0,u=0):
    return dict(keys=n,weight=_money(u))


def _read(db,start,now):
    result={k:{w:_point() for w in ('all','today','hour','rolling24h')} for k in SERIES}
    years={}
    reasons={}
    legacy=_point()
    query="""SELECT kind,sum(n),sum(u),
        coalesce(sum(n) FILTER(WHERE at>=?1),0),coalesce(sum(u) FILTER(WHERE at>=?1),0),
        coalesce(sum(n) FILTER(WHERE at>?2),0),coalesce(sum(u) FILTER(WHERE at>?2),0),
        coalesce(sum(n) FILTER(WHERE at>?3),0),coalesce(sum(u) FILTER(WHERE at>?3),0),
        min(n),min(u),max(n=0 AND u<>0) FROM ledger_buckets GROUP BY kind"""
    for row in db.execute(query,(start,now-3600,now-86400)):
        key,n,u=row[:3]
        if row[9]<0 or row[10]<0 or row[11]:
            raise ValueError('invalid ledger bucket')
        if not n:continue
        if key in SERIES:
            result[key]={s:_point(row[2*i+1],row[2*i+2])for i,s in enumerate(result[key])}
        elif key.startswith('y') and key[1:] in ('1996','1997','1998','1999','2000','2001'):
            years[key[1:]]=[n,_money(u)]
        elif key=='legacy':legacy=_point(n,u)
        elif key.startswith('r/') and not u:reasons[key[2:]]=n
        else:raise ValueError('unknown ledger bucket')
    for label in ('keys','weight'):
        values={k:Decimal(result[k]['all'][label])for k in SERIES}
        if (values['raw']!=values['file_only']+values['file_free'] or
                not Decimal(legacy[label])<=values['active']<=values['file_free'] or
                values['rescued']>values['file_free']):
            raise ValueError('invalid ledger partition')
        i=0 if label=='keys' else 1
        if sum(Decimal(v[i]) for v in years.values())!=values['active']:
            raise ValueError('annual aggregate mismatch')
    return dict(result,active_years=years,legacy_ambiguous=legacy,reasons=reasons)


def totals(db,start,now,reference,*,verify=False):
    """One-time verified seed. Trigger writes roll back with the originating receipt."""
    if db.in_transaction:raise ValueError('pending ledger write')
    schema=dict(db.execute("SELECT name,sql FROM sqlite_master WHERE name GLOB 'ledger_bucket*'"))
    if schema and schema!=SCHEMA:raise ValueError('ledger bucket schema drift')
    if not schema:
        with db:
            db.execute('BEGIN IMMEDIATE')
            for ddl in SCHEMA.values():db.execute(ddl)
            for kind,clock,where in GROUPS:
                db.execute(f'''INSERT INTO ledger_buckets SELECT {kind},{clock},count(*),sum(max(0,units))
                           FROM seen WHERE known=0 AND {where} GROUP BY 1,2''')
            db.execute("""INSERT INTO ledger_buckets SELECT 'r/'||reason,0,count(*),0
                          FROM rejected GROUP BY reason""")
            result=_read(db,start,now)
            if reference(db,start,now)!=result:raise ValueError('initial ledger mismatch')
        return result
    result=_read(db,start,now)
    if verify and reference(db,start,now)!=result:raise ValueError('ledger audit mismatch')
    return result
