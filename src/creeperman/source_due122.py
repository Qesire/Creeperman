"""Local durable recovery priority. Only SourceQueue.claim may create a lease."""
import json
from .sqlite_runtime import initialize_schema

DDL = """
CREATE TABLE IF NOT EXISTS d122_mode(singleton INTEGER PRIMARY KEY,mode INTEGER NOT NULL);
INSERT OR IGNORE INTO d122_mode VALUES(1,0);
CREATE TABLE IF NOT EXISTS d122_todo(
 job TEXT PRIMARY KEY,recovery_id TEXT UNIQUE NOT NULL,generation INTEGER NOT NULL,
 worker TEXT NOT NULL,state TEXT NOT NULL,next_epoch REAL NOT NULL,reason TEXT NOT NULL,
 created REAL NOT NULL,updated REAL NOT NULL,pilot INTEGER NOT NULL DEFAULT 0,prior TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS d122_due ON d122_todo(worker,state,next_epoch,job);
CREATE TABLE IF NOT EXISTS d122_outbox(
 seq INTEGER PRIMARY KEY AUTOINCREMENT,job TEXT NOT NULL,recovery_id TEXT NOT NULL,
 generation INTEGER NOT NULL,worker TEXT NOT NULL,state TEXT NOT NULL,next_epoch REAL NOT NULL,
 reason TEXT NOT NULL,created REAL NOT NULL,sent REAL);
CREATE INDEX IF NOT EXISTS d122_unsent ON d122_outbox(seq) WHERE sent IS NULL;
CREATE TABLE IF NOT EXISTS d122_decision(worker TEXT,pull_id TEXT,body TEXT NOT NULL,PRIMARY KEY(worker,pull_id));
CREATE TRIGGER IF NOT EXISTS d122_created AFTER INSERT ON d122_todo BEGIN
 INSERT INTO d122_outbox(job,recovery_id,generation,worker,state,next_epoch,reason,created)
 VALUES(new.job,new.recovery_id,new.generation,new.worker,new.state,new.next_epoch,new.reason,new.updated);
END;
CREATE TRIGGER IF NOT EXISTS d122_advanced AFTER UPDATE OF state,next_epoch,generation ON d122_todo BEGIN
 INSERT INTO d122_outbox(job,recovery_id,generation,worker,state,next_epoch,reason,created)
 VALUES(new.job,new.recovery_id,new.generation,new.worker,new.state,new.next_epoch,new.reason,new.updated);
END;
CREATE TRIGGER IF NOT EXISTS d122_receipt AFTER INSERT ON source_recovery_receipts
 WHEN new.outcome='lease_rollover_required' BEGIN
 INSERT INTO d122_todo(job,recovery_id,generation,worker,state,next_epoch,reason,created,updated,prior)
 VALUES(new.job,lower(hex(randomblob(16))),1,new.worker,'READY',new.created,'retired_intent',new.created,new.created,new.token)
 ON CONFLICT(job) DO UPDATE SET recovery_id=excluded.recovery_id,generation=d122_todo.generation+1,
 worker=excluded.worker,state='READY',next_epoch=new.created,reason='retired_intent',updated=new.created,prior=new.token;
END;
CREATE TRIGGER IF NOT EXISTS d122_transition AFTER UPDATE OF state ON source_jobs
 WHEN new.state!=old.state AND EXISTS(SELECT 1 FROM d122_todo WHERE job=new.id) BEGIN
 UPDATE d122_todo SET
 state=CASE WHEN new.state='parsed' THEN 'DONE' WHEN new.state='leased' THEN 'LEASED'
 WHEN new.state='queued' THEN 'DEFERRED' ELSE 'STOPPED' END,
 reason=CASE WHEN new.state='queued' THEN 'wait_for_available' ELSE new.state END,
 next_epoch=CASE WHEN new.state='leased' THEN new.lease_until ELSE coalesce(new.available,0) END,
 updated=(julianday('now')-2440587.5)*86400 WHERE job=new.id;
END;
"""

# Additive control transition for confirmed provider waits. Historical D122
# receipts, identities and pending events are retained during this migration.
DEFER_DDL = """
DROP TRIGGER IF EXISTS d122_advanced;
CREATE TRIGGER d122_advanced AFTER UPDATE OF state,next_epoch,generation ON d122_todo
 WHEN new.state IS NOT old.state OR new.next_epoch IS NOT old.next_epoch
   OR new.generation IS NOT old.generation BEGIN
 INSERT INTO d122_outbox(job,recovery_id,generation,worker,state,next_epoch,reason,created)
 VALUES(new.job,new.recovery_id,new.generation,new.worker,new.state,new.next_epoch,new.reason,new.updated);
END;
CREATE TRIGGER IF NOT EXISTS d123_inspection_deferred AFTER INSERT ON source_recovery_receipts
 WHEN new.outcome='inspection_deferred' BEGIN
 INSERT INTO d122_todo(job,recovery_id,generation,worker,state,next_epoch,reason,created,updated,prior)
 VALUES(new.job,lower(hex(randomblob(16))),1,new.worker,'DEFERRED',
        json_extract(new.reply,'$.next_epoch'),'inspection_provider_wait',new.created,new.created,new.token)
 ON CONFLICT(job) DO UPDATE SET recovery_id=excluded.recovery_id,generation=d122_todo.generation+1,
 worker=excluded.worker,state='DEFERRED',next_epoch=excluded.next_epoch,
 reason=excluded.reason,updated=new.created,prior=new.token;
END;
"""

def initialize(db):
    initialize_schema(db,'source-directed-122',DDL)
    initialize_schema(db,'source-directed-123-deferrals',DEFER_DDL)

def seed(db, jobs, now):
    for job in jobs:
        db.execute("""INSERT OR IGNORE INTO d122_todo(job,recovery_id,generation,worker,state,next_epoch,reason,created,updated,prior)
        SELECT j.id,lower(hex(randomblob(16))),1,r.worker,
        CASE WHEN j.state='parsed' THEN 'DONE' WHEN j.state='leased' THEN 'LEASED'
             WHEN j.state='queued' AND j.available<=? THEN 'READY'
             WHEN j.state='queued' THEN 'DEFERRED' ELSE 'STOPPED' END,
        coalesce(j.lease_until,j.available,0),j.state,r.created,?,r.token
        FROM source_jobs j JOIN source_recovery_receipts r ON r.job=j.id
        WHERE j.id=? AND r.outcome='lease_rollover_required' ORDER BY r.created DESC LIMIT 1""",(now,now,job))

def validate(hint):
    if hint is not None and (type(hint)!=dict or set(hint)!={'job','recovery_id','generation'}
            or type(hint['generation'])!=int or not 0<hint['generation']<2**63
            or any(not isinstance(hint[k],str) or not 0<len(hint[k])<=128 for k in ('job','recovery_id'))):
        raise ValueError('invalid recovery hint')

def defer(db, row, now, reason, wait=15):
    db.execute("""UPDATE d122_todo SET state='DEFERRED',next_epoch=?,reason=?,updated=?
    WHERE job=? AND recovery_id=? AND generation=? AND state IN ('READY','DEFERRED')""",
    (now+wait,reason,now,row['job'],row['recovery_id'],row['generation']))

def pick(db, worker, now, formats, hint, custody_only):
    mode=db.execute("SELECT mode FROM d122_mode WHERE singleton=1").fetchone()[0]
    if not mode:
        return None
    params=[worker,now,mode]
    extra=''
    if hint:
        extra=' AND d.job=? AND d.recovery_id=? AND d.generation=?'
        params.extend(hint[k] for k in ('job','recovery_id','generation'))
    todo=db.execute("""SELECT d.* FROM d122_todo d WHERE worker=? AND state IN ('READY','DEFERRED')
      AND next_epoch<=? AND (?=2 OR pilot=1)"""+extra+" ORDER BY next_epoch,created,job LIMIT 1",params).fetchone()
    if not todo:
        return None
    ident=todo['job']
    row=db.execute("""SELECT m.*,j.task FROM source_record_members m JOIN source_jobs j ON j.id=m.job
        WHERE m.job=? AND m.state='queued' AND j.state='queued' AND j.token IS NULL
        AND m.available<=? AND j.available<=?""",(ident,now,now)).fetchone()
    if not row or row['format'] not in formats:
        defer(db,todo,now,'member_not_ready' if not row else 'worker_format',30)
        return None
    if custody_only and not db.execute("SELECT 1 FROM temp.source_claim_custody WHERE job=?",(ident,)).fetchone():
        defer(db,todo,now,'custody_filter')
        return None
    lane=db.execute("SELECT * FROM source_record_lanes WHERE record_key=? AND priority=? AND queued_files>0",
                      (row['record_key'],row['priority'])).fetchone()
    if not lane:
        defer(db,todo,now,'lane_unavailable',30)
        return None
    return todo,lane,row

def finish(db,worker,pull,hint):
    record=db.execute('SELECT * FROM d122_todo WHERE job=?',(hint['job'],)).fetchone()
    result=dict(hint)
    if not record or record['worker']!=worker:
        result['status']='unavailable'
    elif any(record[k]!=hint[k] for k in ('generation','recovery_id')):
        result['status']='superseded'
    else:
        result.update(status=record['state'],next_epoch=record['next_epoch'],reason=record['reason'])
    db.execute('INSERT INTO d122_decision VALUES(?,?,?)',(worker,pull,json.dumps(result)))

def replay(db,worker,pull,hint):
    row=db.execute("SELECT body FROM d122_decision WHERE worker=? AND pull_id=?",(worker,pull)).fetchone()
    if not row:
        return None
    result=json.loads(row[0])
    if any(result[k]!=hint[k] for k in hint):
        raise ValueError('conflicting recovery request')
    return result
