"""Run over pinned management SSH from the explicitly selected authority edge."""
import json,sqlite3,time
uri='file:source-hub/queue.sqlite3?mode='+('rw' if action=='ack' else 'ro')
conn=sqlite3.connect(uri,uri=True,timeout=8)
conn.row_factory=sqlite3.Row
q=conn.execute
mode=q('SELECT mode FROM d122_mode WHERE singleton=1').fetchone()['mode']
def verification(worker,body,row,now):
    if not row or row['worker']!=worker:return 'unknown'
    if any(row[k]!=body[k] for k in ('recovery_id','generation')) or row['state'] in ('DONE','STOPPED','LEASED'):
        return 'superseded'
    if row['state'] in ('READY','DEFERRED') and row['next_epoch']<=now and (mode==2 or mode==1 and row['pilot']):
        return 'deliver'
    return 'wait'
if action=='list':
    if not mode:out=[]
    else:
        scope=json.dumps(values) if isinstance(values,list) else None
        # Only send the latest version per job. Old transitions are never actionable.
        out=[dict(row) for row in q("""WITH latest AS (
            SELECT job,max(seq) AS seq FROM d122_outbox WHERE sent IS NULL GROUP BY job)
            SELECT t.job,t.recovery_id,t.generation,t.worker,t.state,t.next_epoch,l.seq
            FROM latest l JOIN d122_todo t ON t.job=l.job
            WHERE (?=2 OR t.pilot=1) AND (? IS NULL OR t.job IN (SELECT value FROM json_each(?)))
            ORDER BY row_number() OVER(PARTITION BY t.worker ORDER BY l.seq),l.seq LIMIT 25""",(mode,scope,scope))]
elif action=='cohort':
    out=[r['job'] for r in q("SELECT job FROM d122_todo WHERE state IN ('READY','DEFERRED','LEASED') ORDER BY created,job")]
elif action=='pilot':
    out=[dict(r) for r in q("""WITH ready AS (
        SELECT job,recovery_id,generation,worker,
          row_number() OVER (PARTITION BY worker ORDER BY next_epoch,created,job) AS n
        FROM d122_todo WHERE state IN ('READY','DEFERRED')
        AND next_epoch<=? AND (?=2 OR pilot=1)
    ) SELECT job,recovery_id,generation FROM ready WHERE n<=2 ORDER BY worker,n LIMIT 6""",(time.time(),mode))]

elif action=='verify':
    worker,body=values
    row=q('SELECT recovery_id,generation,worker,state,next_epoch,pilot FROM d122_todo WHERE job=?',(body['job'],)).fetchone()
    out=verification(worker,body,row,time.time())
elif action=='verify_many':
    worker,bodies=values
    if not isinstance(bodies,list) or not 1<=len(bodies)<=10:raise ValueError('invalid verification batch')
    # One indexed join, one SQLite connection and one SSH process for the batch.
    rows=q("""SELECT e.key,t.job,t.recovery_id,t.generation,t.worker,t.state,t.next_epoch,t.pilot
        FROM json_each(?) e LEFT JOIN d122_todo t ON t.job=json_extract(e.value,'$.job')
        ORDER BY CAST(e.key AS INTEGER)""",(json.dumps(bodies),)).fetchall()
    now=time.time()
    out=[verification(worker,body,row if row['job'] is not None else None,now)
         for body,row in zip(bodies,rows)]
elif action=='ack':
    if len(values)>25:raise ValueError('invalid receipt length')
    # Bound contention. Retry the same ACK locally rather than publishing a second batch.
    limits=json.dumps(values)
    for attempt in range(3):
        try:
            with conn:
                q("BEGIN IMMEDIATE")
                out=q("""UPDATE d122_outbox AS o SET sent=?
                         WHERE sent IS NULL AND EXISTS (
                           SELECT 1 FROM json_each(?) AS e
                           WHERE o.job=json_extract(e.value,'$[0]')
                           AND o.seq<=json_extract(e.value,'$[1]'))""",(time.time(),limits)).rowcount
            break
        except sqlite3.OperationalError as exc:
            if attempt>=2 or not any(x in str(exc).lower() for x in ('locked','busy')):raise
            time.sleep(.1*2**attempt)

else:
    raise ValueError('unrecognized operation')
print(json.dumps(out))
