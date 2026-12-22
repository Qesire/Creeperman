from copy import deepcopy
import hashlib
import sqlite3
from types import SimpleNamespace

import pytest

from creeperman.d140 import catalog_copies as cc, edition_recheck as er
from creeperman.d140.common import fingerprint, wire, decode


body = b"Periodical audit. Independent retained text."
file = 'A Directory_djvu.txt'


def base():
    return dict(schema=er.VERSION, id='retained-1', date='1997-08', year=1997, title='A Directory',
                observation_digest='3'*64, source_file=file, meta=dict(bytes=400, sha256="1"*64,
                url='https://archive.org/metadata/retained-1'), ocr=dict(bytes=len(body),
                sha256=hashlib.sha256(body).hexdigest(),
                url='https://archive.org/download/retained-1/A%20Directory_djvu.txt'))


def member():
    return dict(metadata=dict(identifier='retained-1', title='A Directory', date='1997-08'),
                files=[dict(name=file, size=str(len(body)),sha1=hashlib.sha1(body, usedforsecurity=False).hexdigest())])


@pytest.mark.parametrize("field,other", [("id", "some-other-item"), ("year", 2020), ("source_file","../file")])
def test_scope_must_bind_url_field_and_hash(field,other):
    v = base()
    approval = fingerprint(v)
    v[field] = other
    with pytest.raises(ValueError):
        er.plan(v, approval)
    with pytest.raises(ValueError):
        er.plan(v, fingerprint(v))


@pytest.mark.parametrize("case", ["ok", "wrong_sha","dark","changed_issue","private","robots","missing"])
def test_recovery_single_ledger(monkeypatch,tmp_path,case):
    value = base()
    approval = fingerprint(value)
    events = []
    doc = member()
    if case == "private":
        doc['files'][0]['private'] = True
    if case == "changed_issue":
        doc['metadata']['date']='1997-09'
    if case == "dark":
        doc['is_dark'] = True
    if case == "missing":
        doc['files'].clear()
    path = tmp_path / 'd.sqlite'
    grants = []
    def reserve(db, row, now, attempt, *, node):
        assert db.in_transaction and node == 'seeder'
        grants.append(1)
        return 1,dict(expires_at=now+20, provider="ia")
    front=SimpleNamespace(kind="recorded", lease_seconds=10, path=path,
                          providers={"ia":{"hosts":["archive.org"],"ia_item_servers":True}}, _reserve=reserve)
    class Transfer:
        def __init__(self, lease, cost, persist, **opts):
            assert lease["grant"]["ia_item_servers"] and lease["grant"]["hosts"] == ["archive.org"]
            self.cost,self.persist=cost,persist
        def read(self,url,buffer,length,*,exact,redirects):
            events.append(url)
            self.cost["requests"]+=1
            self.persist(self.cost)
            if case=="robots":
                raise er.Stop("robots_denied")
            if url==value["meta"]["url"]:
                assert not exact and not redirects
                buffer.write(wire(doc))
            else:
                assert exact and redirects and length==len(body) and url==value["ocr"]["url"]
                buffer.write(body if case!="wrong_sha" else body[::-1])
            return url, {}
    reconciled=[]
    monkeypatch.setattr(er.gate,"reconcile",lambda *args,**kwargs:reconciled.append(args[2]["requests"]))
    bot=cc.Copies(front,front,"offline",transfer=Transfer)
    with pytest.raises(ValueError):
        er.recover(bot,dict(value,id='x'),approved=approval)
    out,raw=er.recover(bot,value,approved=approval)
    assert len(grants)==1 and reconciled==[len(events)]
    if case=="ok":
        assert raw["ocr"]==body and out["state"]=="received" and not out["meta_exact"]
    else:
        assert "ocr" not in raw and out["state"] in ("inspection_failed","robots_denied")
        assert len(events)==(2 if case=="wrong_sha" else 1)
    assert er.recover(bot,value,approved=approval)[0]["state"]=="prior"
    assert len(grants)==1 and reconciled==[len(events)]
    with cc.database(path)as db:
        row=db.execute("select cost,response from catalogue_copy_attempt").fetchone()
        assert decode(row[0])==out["cost"] and decode(row[1])==out


def test_repeat_receipt_cannot_get_new_scope():
    a=base()
    b=deepcopy(a)
    b['meta']['sha256']='b'*64
    assert er.plan(a,fingerprint(a))==er.plan(b,fingerprint(b))
