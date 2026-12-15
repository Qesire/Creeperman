import sqlite3
import json
import time
import pytest
from creeperman.recall_file_filter import file_reason
from creeperman import recall_clean_ledger as clean
from creeperman import recall_collection as raw

@pytest.mark.parametrize('name,record',[
    ('apache.so',dict(role='ambiguous_filename',member='ports/www/pkg-plist')),
    ('attachment.pl',dict(flags=['possible_file_or_code_token'],raw_token='/attachments/a/attachment.pl')),
    ('news.pm',dict(member='ports/editors/pkg-plist',role='network_literal')),
    ('mail.sl',dict(member='ports/aaa/pkg/PLIST')),
    ('abc.py',dict(member='xyz/ABC.py')),
    ('draft-web-01.ps',{}),('rfc1234.ps',{}),
    ('addmodule.sh',dict(raw_token=r'bin\addmodule.sh'))])
def test_file_context(name,record):
    assert file_reason(record,name)

@pytest.mark.parametrize('name',['news.pm','rfc1234.ps','apache.so','x.py'])
def test_no_suffix_ban(name):
    assert not file_reason(dict(literal_url='https://'+name+'/file.zip',member='a/pkg-plist'),name)
    assert not file_reason(dict(role='ambiguous_filename',flags=['possible_file_or_code_token'],
                                member='a/'+name,literal_url='https://'+name+':443/path'),name)

@pytest.mark.parametrize('record',[
    dict(role='ambiguous_filename',member='ports/mail/adcomplain/files/patch-aa',rank=4),
    dict(role='ambiguous_filename',rank=1),
    dict(flags=['unlinked_literal','possible_file_or_code_token'],role='literal_domain'),
    dict(risk='possible file name, archive path or source code token'),
])
def test_weak_label_admitted_for_discovery_only(record):
    assert not file_reason(record,'amur.su')
    assert clean.weak(record,'amur.su')==1

def test_exact_context_never_blacklists_name():
    record=dict(role='literal_domain',flags=['possible_file_or_code_token'],
                sha256='908d3236c4b7606b36fe7a2e9dd65373353563ab4b6a3f6862575748b532f1de',
                locator='mbox 7; date byte 10556; hostname bytes [10945,10958) after gzip')
    assert file_reason(record,'attachment.pl')=='verified_file_context'
    assert not file_reason(dict(record,sha256='e'*64),'attachment.pl')
    assert not file_reason(dict(record,locator='other'),'attachment.pl')
    assert not file_reason(dict(record,literal_url='https://attachment.pl/'),'attachment.pl')
    assert file_reason(dict(record,raw_token='https://site.org/attachment.pl'),'attachment.pl')
    assert not file_reason(dict(record,raw_token='//attachment.pl/download.html'),'attachment.pl')
    assert file_reason(dict(role='ambiguous_filename',member='pkg/PLIST.sed'),'abstract.py')
    assert file_reason(dict(minimized_witness=True,locator='path/Demo/www2.py:byte:26'),'www2.py')
    assert not file_reason(dict(role='web_url_host',member='pkg/PLIST'),'x.py')

def test_full_and_repeat():
    q=sqlite3.connect(':memory:')
    q.executescript(raw.SCHEMA)
    out=sqlite3.connect(':memory:')
    def insert(n,t,rows):
        raw.collect(q,str(n)*64,'test',4,rows)
        with q:
            q.execute('UPDATE batches SET at=? WHERE digest=?',(t,str(n)*64))
            q.execute("UPDATE names SET revision=6,amask=0,bmask=CASE WHEN h='known.org' THEN 16 ELSE 0 END")
    def go(rev=6):
        return clean.sync(q,out,q.execute('select rowid,digest,n,at from batches order by rowid').fetchall(),
                          {'pm':5000,'org':7101},{'pm','org'},'test',rev)
    r=dict(hostname='news.pm',year=2000)
    f=dict(r,role='filename')
    insert(1,10,[f,dict(r,hostname='known.org'),dict(r,year=None),dict(r,hostname='unknown.invalid')])
    assert go()==1
    assert clean.totals(out,11,15)['file_only']['all']==dict(keys=1,weight='0.5000')
    assert not out.execute('select * from active_candidates').fetchall()
    insert(3,14,[r,r,f,dict(f,year=1999)])
    assert go()==1 and go()==0
    assert out.execute('select * from active_candidates').fetchall()==[('news.pm',2000,14,'3'*64,1,2,5000)]
    insert(2,14,[r])
    go()
    assert out.execute('select digest from active_candidates').fetchone()==('2'*64,)
    t=clean.totals(out,11,15)
    assert t['rescued']['today']['keys']==1 and t['file_only']['all']['keys']==1
    assert t['active']['all']['weight']=='0.5000'
    assert t['reasons']=={'filename_role':3}
    q.execute('update batches set at=17')
    q.commit()
    with pytest.raises(ValueError,match='mutation'):go()


def test_status_across_immutable_publication_and_increment(tmp_path):
    edge=tmp_path
    (edge/'node.json').write_text('{"model":"weights.json"}')
    (edge/'weights.json').write_text('{"tld":["org"],"lang":["eng"],"perc_of_tld":[71.01]}')
    state=edge/'recall'
    state.mkdir()
    destination=edge/'filtered'
    destination.mkdir()
    binding={'baseline_id':'merge261121-3','id':'anchor'}
    q=sqlite3.connect(state/'recall.sqlite3')
    q.executescript(raw.SCHEMA)
    with q:q.execute("insert into meta values('baseline','anchor')")
    def publish(letter,records):
        raw.collect(q,letter*64,'inbox/'+letter,14,records)
        with q:q.execute('update names set amask=0,bmask=0,revision=6')
        raw._layered(q,state,binding,6,clean.weights(edge/'weights.json'),300000,1200,False,{},time.monotonic())
        return clean.run(edge,destination,{'org'},'code')
    item=dict(hostname='project.org',year=2000)
    first=publish('a',[dict(item,role='filename'),dict(item,hostname='other.org',role='ambiguous_filename')])
    assert first['file_only']['all']['keys']==1
    assert first['legacy_ambiguous']==dict(keys=1,weight='0.7101')
    assert first['active']['all']=={'keys':1,'weight':'0.7101'}
    next_report=publish('b',[item,dict(item,hostname='third.org'),dict(item,hostname='other.org')])
    assert next_report['legacy_ambiguous']==dict(keys=0,weight='0.0000')
    assert next_report['added_batches']==1 and next_report['rescued']['all']['keys']==1
    assert next_report['active']['all']==dict(keys=3,weight='2.1303')
    stable=(destination/'status.json').read_bytes()
    assert json.loads(stable)==next_report
    with pytest.raises(ValueError,match='drift'):
        clean.run(edge,destination,{'org'},'tampered')
    assert (destination/'status.json').read_bytes()==stable
    q.close()
