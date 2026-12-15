import hashlib
import pytest
from creeperman.recall_intake import annotated,bind_source,pin_once,check_row,materialized


def test_no_cross_label_or_snapshot(tmp_path):
    data=b'{}\n'
    sha=hashlib.sha256(data).hexdigest()
    prior=dict(version='export35',snapshot='b'*64,cursor=5)
    s=dict(label='z3',version='export35',previous='b'*64,start=5,cursor=8,anchor='a'*64,
           keys=1,sha256=sha,file='observations-'+sha[:16]+'.jsonl')
    bind_source(s,'z3','export35',prior,data)
    for bad in [dict(label='z4'),dict(version='export36'),dict(previous='a'*64),
                dict(start=4),dict(cursor=3),dict(keys=0),dict(file='../x')]:
        with pytest.raises(ValueError):
            bind_source({**s,**bad},'z3','export35',prior,data)
    target=tmp_path/'producer.json'
    pin_once(target,data)
    pin_once(target,data)
    with pytest.raises(ValueError):pin_once(target,b'null')
    assert target.read_bytes()==data


@pytest.mark.parametrize('field', ['literal_url','year','flags','date_offset','byte_offset','locator','year_basis','sha256'])
def test_full_immutable_row(field):
    base=dict(hostname='h.org',year=1999,edition='pub1999',publication='Guide 1999',flags=[],
              literal_url='https://h.org/',date_offset=10,byte_offset=100,locator='msg:101',sha256='d'*64)
    source=annotated(base)
    row=materialized(source,'in',1)
    check_row(row,source,'in',1)
    with pytest.raises(ValueError):check_row({**row,field:'changed'},source,'in',1)
    with pytest.raises(ValueError):check_row(row,source,'in',0)
    assert base['flags']==[]

