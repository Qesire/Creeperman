"""Read-only D112 cohort counts. No provider calls, identifiers or evidence output."""
import json
import sqlite3
import time
from contextlib import closing
from pathlib import Path

def report(registry,queue):
    with closing(sqlite3.connect(registry.resolve(strict=True).as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
        db.execute('pragma trusted_schema=off')
        db.execute('attach database ? as source',(queue.resolve(strict=True).as_uri()+'?mode=ro',))
        db.execute('pragma query_only=on')
        db.execute('begin')
        pages=[dict(zip(('page','at','received','added','cloud','windows','deferred'),r)) for r in db.execute("""
            with chosen as (select id,at,received,added,sha from source.searches
                     where state='ok' and topic like 'gain112-%')
            select q.id,q.at,q.received,q.added,
            (select count(*) from source.editions where query_sha256=q.sha),
            (select count(*) from source.win64 where query_sha256=q.sha),
            (select count(*) from source.shelf64 where query_sha256=q.sha)
            from chosen q order by q.id""")]
        if any(r['added']!=r['cloud']+r['windows']+r['deferred'] for r in pages):
            raise ValueError('unbalanced queue')
        nodes=[dict(zip(('page','node','allocated','returned','ok','observations','urls'),r)) for r in db.execute("""
            select q.id,case when j.node like 'aws%' then 'AWS' when j.node like 'az%' then 'Azure' else 'other' end,
                   count(*),count(d.id),coalesce(sum(d.outcome='ok'),0),coalesce(sum(d.n),0),coalesce(sum(d.urls),0)
            from source.searches q join source.editions e on q.sha=e.query_sha256
            join jobs j on j.id=e.id left join done d on d.id=j.id
            where q.state='ok' and q.topic like 'gain112-%'
            group by 1,2 order by 1,2""")]
        return dict(at=int(time.time()),pages=pages,nodes=nodes)

if __name__=='__main__':
    folder=Path.cwd()
    print(json.dumps(report(folder/'registry.sqlite3',folder/'autosupply61/queue.sqlite3')))
