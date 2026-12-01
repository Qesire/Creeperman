import json
import sqlite3
from decimal import Decimal
from pathlib import Path
from runpy import run_path

import pytest
from creeperman.catalog import SCHEMA,review_export
from creeperman import baseline_index as index
from creeperman.core import YEARS, audit_binding, bit, canonical, sha
from creeperman.gate0 import screen
from creeperman.source_precheck import DDL, emit_precheck

make = run_path(str(Path(__file__).resolve().parents[1]/'examples/make_fixture.py'))['make']


def test_compiled_matches_real_keys_and_fails_on_corruption(tmp_path,monkeypatch):
    base,audit,model,_=make(tmp_path/'fixture')
    monkeypatch.setattr(index,'STRIDE',4)
    monkeypatch.setattr(index,'HASH_BLOCK',5)
    binding,annual=audit_binding(audit,model)
    dest=index.build(base,audit,model)
    query={y:{'example.com','www.example.com','same.org','other.net'} for y in YEARS}
    matches=index.matching_masks(base,annual,binding,dest,query)
    assert matches=={'example.com':bit(1996)|bit(1998),'www.example.com':bit(1996),'same.org':63}
    raw=(base/'2000.txt').read_bytes()
    (base/'2000.txt').write_bytes(raw.replace(b'same',b'lame'))
    with pytest.raises(ValueError,match='fingerprint'):
        index.matching_masks(base,annual,binding,dest,{y:set() for y in YEARS})
    (base/'2000.txt').write_bytes(raw)
    manifest=json.loads((dest/'baseline-manifest.json').read_bytes())
    path=dest/(manifest['years']['1996']['index_sha256']+'.bin')
    path.write_bytes(path.read_bytes()[1:])
    with pytest.raises(ValueError,match='index fingerprint'):
        index.matching_masks(base,annual,binding,dest,query)


def test_review_export_gates_original_date_baseline_prior_and_duplicate(tmp_path):
    base,audit,model,_=make(tmp_path/'fixture')
    authority=audit_binding(audit,model)[0]['id']
    prior=tmp_path/'prior.jsonl'
    prior.write_bytes(canonical({'authority':authority,'validation_status':'verified_web_year','hostname':'old.net','year':1996}))
    catalog=tmp_path/'catalog.sqlite'
    digest='a'*64
    with sqlite3.connect(catalog) as db:
        db.executescript(SCHEMA)
        db.execute("INSERT INTO manifests VALUES ('m','j','online',?,'{}')",(authority,))
        for i,(h,extra) in enumerate([('same.org',{}),('old.net',{}),('new.net',{}),('new.net',{}),
                             ('bad.net',{'actual_timestamp':'19970101000000'}),('other.net',{'headers':{'content-type':'text/html',
                                 'link':'<http://other.net/>; rel="original"'}}),
                             ('bare.net',{'actual_original':'http://www.bare.net/'}),
                             ('moved.net',{'headers':{'content-type':'text/html',
                                 'link':'<http://www.moved.net/>; rel="original"'}}),
                             ('bad.org',{'archive_digest_matches_received_body':False}),('missing.net',{'headers':None}),
                             ('empty.net',{'provider':''}),('oversight.net',{'response_ref':{'bytes':True,'sha256':digest}})]):
            r={'action':'replay','state':'replay_review','hostname':h,'year':1996,'actual_timestamp':'19960101000000',
               'actual_original':'https://'+h+'/','provider':'ia','http_status':200,'body_sha256':digest,
               'response_ref':{'sha256':digest,'bytes':13},'headers':{'content-type':'text/html'},**extra}
            db.execute("INSERT INTO results VALUES ('m',?,?)",(i,json.dumps(r)))
    out=tmp_path/'review.jsonl'
    stats=review_export(catalog,out,authority,baseline=base,audit=audit,model=model,reviewed=prior)
    assert [stats[k] for k in ('source_rows','invalid_structure','baseline_keys','previously_reviewed','redundant_records','exported_keys')]==[12,7,1,1,1,2]
    assert [r['hostname'] for r in map(json.loads,out.read_bytes().splitlines())]==['new.net','other.net']


def test_gate_union_and_bulk_admission(tmp_path):
    base,audit,model,_=make(tmp_path/'fixture')
    ledger=tmp_path/'reviewed'
    ledger.write_bytes(b'')
    rows=tmp_path/'keys'
    rows.write_bytes(b''.join(canonical({'year':1996,'hostname':h}) for h in ['example.com','outside.com']))
    url='https://archive.org/download/edition/disk.iso'
    spec={'scope':'source','coverage':'complete','date_status':'observed','date_basis':'dated issue catalogue',
          'coverage_evidence':str(rows),'coverage_evidence_sha256':sha(rows),'keys':str(rows),'keys_sha256':sha(rows),'bulk_url':url,'bulk_bytes':101}
    manifest=tmp_path/'inputs'
    manifest.write_bytes(canonical([spec,{**spec,'scope':'overlap'},{**spec,'scope':'unavailable','coverage':'unknown'}]))
    result=screen(manifest,base,audit,model,ledger,Decimal('10'),tmp_path/'capacity')
    assert result['bounded_union_eed']=='0.6321' and result['all_sources_upper_eed'] is None
    assert result['scopes']['unavailable']['upper_eed'] is None
    receipt=tmp_path/'capacity/report.json'
    with sqlite3.connect(':memory:') as db:
        db.executescript(DDL)
        db.execute("CREATE TABLE settings(key TEXT PRIMARY KEY,value TEXT)")
        for with_receipt,expected in [(False,'index_required'),(True,'needs_review')]:
            out=tmp_path/str(with_receipt)
            out.mkdir()
            report=emit_precheck(db,[{'url':url,'size':101}],out,gate_receipt=receipt if with_receipt else None,reviewed=ledger)
            assert report['decisions']=={expected:1}
        indexes = tmp_path/'indexes'
        indexes.mkdir()
        large = 100 * 1024 * 1024
        report = emit_precheck(db, [
            {'url':'https://example.org/2001.cdx.gz','size':large},
            {'url':'https://example.org/2001.warc.gz','size':large}
        ], indexes)
        assert report['decisions'] == {'needs_review':1, 'index_required':1}
        ledger.write_bytes(b'\n')
        with pytest.raises(ValueError,match='ledger'):
            emit_precheck(db,[],out,gate_receipt=receipt,reviewed=ledger)
