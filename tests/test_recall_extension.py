import json
from hashlib import sha256
import sqlite3
from contextlib import closing

import pytest
from creeperman import recall_extension as lane


def put(p,obj):
    p.parent.mkdir(parents=True,exist_ok=True)
    raw=obj if isinstance(obj,bytes) else json.dumps(obj).encode()
    p.write_bytes(raw)
    return sha256(raw).hexdigest()


def prepare(root,other='book2'):
    out=root/'next'
    row=dict(id='Book1',doc_index=0,query_sha256='f'*64)
    note=dict(rows=1,sources={'f'*64:dict(docs=1)})
    base={k:put(root/k,b'') for k in ['creeperman/__init__.py','creeperman/recall_offline.py',
                'creeperman/recall_crosscheck.py','creeperman/recall_editions.py','labels']}
    d=base['plan.jsonl']=put(root/'plan.jsonl',row)
    base['plan.sha256']=put(root/'plan.sha256',d.encode())
    base['catalogue.json']=put(root/'catalogue.json',dict(note,sha256=d))
    new=json.dumps(dict(row,id=other)).encode()
    k=sha256(new).hexdigest()
    put(out/(k+'.jsonl'),new)
    extra={k:dict(plan=k,note=put(out/(k+'.json'),dict(note,sha256=k)))}
    return out,put(out/'release.json',dict(base=put(root/'checks.json',base),append=extra,rows=2))


def test_pin_both_plans(tmp_path):
    ext,seal=prepare(tmp_path)
    plan,_=lane.load(tmp_path,ext,seal)
    assert [r['id'] for r in plan]==['Book1','book2']
    for path in (tmp_path/'plan.jsonl',next(ext.glob('*.jsonl')),ext/'release.json'):
        original=path.read_bytes()
        path.write_bytes(original+b' ')
        with pytest.raises(ValueError):lane.load(tmp_path,ext,seal)
        path.write_bytes(original)


def test_duplicate_extension(tmp_path):
    with pytest.raises(ValueError,match='duplicate'):lane.load(tmp_path,*prepare(tmp_path,'bOok1'))


def test_pause_pending_and_cooling():
    with closing(sqlite3.connect(':memory:')) as db:
        db.executescript("""create table done(id,body);create table control(name);
            create table retry(id,after_at);insert into done values('old',NULL);
            insert into retry values('new',122);""")
        plan=[dict(id='old'),dict(id='new')]
        assert not lane.ready(db,plan,121)
        assert lane.ready(db,plan,122)
        db.execute("insert into control values('provider_stop')")
        assert not lane.ready(db,plan,123)
        db.execute("update done set body=1")
        assert lane.ready(db,plan,123)
