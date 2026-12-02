import hashlib
import json
import os
import sqlite3
from contextlib import closing

import pytest

from creeperman import optical_catalog
from creeperman.optical_intake import ingest
from creeperman.source_frontier import Frontier

ROOT = 'http://cd.textfiles.com/amigaacs/'
LISTING = b'<title>Index of /amigaacs/</title><a href="AmigaReport/">AmigaReport</a>'


@pytest.fixture
def frontier(tmp_path):
    f = Frontier(tmp_path / 'state.sqlite')
    optical_catalog.initialize(f, [ROOT])
    try:
        yield f
    finally:
        f.close()


def test_idle_complete_manifest_does_not_wake_external_workers(frontier, tmp_path):
    manifest = tmp_path / "unchanged.jsonl"
    manifest.write_text(ROOT + "\n", encoding="utf-8")
    assert ingest(frontier, manifest)["leads"] == 1
    with closing(sqlite3.connect(tmp_path / "state.sqlite")) as observer:
        generation = observer.execute("PRAGMA data_version").fetchone()
        assert ingest(frontier, manifest)["processed"] == 0
        assert generation == observer.execute("PRAGMA data_version").fetchone()


def test_intake_boundaries_append_replacement_and_reopen(frontier, tmp_path):
    manifest = tmp_path / 'inbox.txt'
    assert 'unavailable' in ingest(frontier, manifest)
    manifest.write_text(f'{ROOT}One/\n{ROOT}Wrong.iso\nhttps://example.org/out/\n{ROOT}Two/\n', encoding='utf-8-sig')
    a = ingest(frontier, manifest, limit=2)
    assert (a['processed'],a['leads'],a['errors'],a['complete']) == (2,1,1,False)
    resumed = Frontier(tmp_path / 'state.sqlite')
    try:
        b = ingest(resumed, manifest, limit=2)
        assert (b['processed'],b['leads'],b['errors'],b['complete']) == (2,1,2,True)
        assert not ingest(resumed, manifest)['processed']
        with manifest.open('a', encoding='utf-8') as fp:
            fp.write(f'{ROOT}Three/\n')
        assert ingest(resumed, manifest)['processed'] == 1
        replacement = tmp_path / 'replace.txt'
        replacement.write_text(f'{ROOT}Four/\n')
        os.replace(replacement, manifest)
        assert ingest(resumed, manifest)['processed'] == 1
        assert [r[0] for r in resumed.db.execute('SELECT url FROM optical_tasks ORDER BY url')] == [
            ROOT+x+'/' for x in ('Four','One','Three','Two')]
    finally:
        resumed.close()


def test_snapshot_waiting_recovery_and_independent_errors(frontier, tmp_path):
    path = tmp_path / 'list.jsonl'
    sha = hashlib.sha256(LISTING).hexdigest()
    items = [{'url': ROOT, 'snapshot': 'pending.html','body_sha256':sha},
             {'url': ROOT+'Bad/', 'snapshot':'../secrets'},
             {'url': ROOT+'Disk/', 'snapshot':r'C:\secrets.txt'},
             {'url': ROOT+'manifest/', 'snapshot':'snap/ok.html'}]
    (tmp_path/'snap').mkdir()
    (tmp_path/'snap'/'ok.html').write_bytes(b'<h1>Index of /</h1>')
    path.write_text('{broken\n' + '\n'.join(map(json.dumps,items))+'\n')
    a = ingest(frontier, path)
    assert (a['processed'],a['snapshots'],a['errors'],a['pending_snapshots']) == (5,1,3,1)
    assert [r[0] for r in frontier.db.execute('SELECT url FROM optical_tasks')] == [ROOT+'manifest/']
    (tmp_path/'pending.html').write_bytes(b'wrong')
    b = ingest(frontier, path)
    assert b['processed'] == b['recovered'] == 0 and b['pending_snapshots'] == 1
    (tmp_path/'pending.html').write_bytes(LISTING)
    c = ingest(frontier, path)
    assert (c['processed'],c['recovered'],c['snapshots'],c['pending_snapshots']) == (0,1,1,0)
    assert list(frontier.db.execute('SELECT sha FROM optical_tasks WHERE url=?',(ROOT,)))[0][0] == sha


def test_json_envelope_body_reuse_and_no_polling_after_eof(frontier, tmp_path, monkeypatch):
    path = tmp_path / 'roots.json'
    with frontier.db:
        sha = frontier.put_body(LISTING)
        frontier.import_document_bytes(b'<title>Index of /two</title>', 'html', ROOT+'Two', 'optical')
    roots = [{'url':ROOT[:-1], 'body_sha256':sha, 'links':0},
             {'url':ROOT+'Two/'}, {'url':ROOT+'Three/', 'body_sha256':'1'*64}]
    path.write_text(json.dumps({'roots':roots,'interrupted_operation':{'state':'incomplete'}}, indent=2))
    a = ingest(frontier,path,limit=1)
    b = ingest(frontier,path,limit=2)
    assert a['snapshots'] == b['snapshots'] == b['leads'] == 1
    assert b['complete']
    assert dict(frontier.db.execute('SELECT url,state FROM optical_tasks')) == {
        ROOT:'saved', ROOT+'Two/':'saved', ROOT+'Three/':'queued'}
    monkeypatch.setattr('creeperman.optical_intake._read_json', lambda *args: pytest.fail('reparsed completed envelope'))
    assert ingest(frontier,path)['processed'] == 0


def test_manifest_oversize_line_and_append_without_newline(frontier,tmp_path):
    p=tmp_path/'inbox'
    p.write_bytes(b'x'*150000 + b'\n' + (ROOT+'After/').encode())
    for _ in range(3):
        result=ingest(frontier,p,limit=1)
        assert result['errors'] == 1
    assert ingest(frontier,p)['leads'] == 1
    with p.open('ab') as f:
        f.write(('\n'+ROOT+'B/\n').encode())
    assert ingest(frontier,p)['leads'] == 1


def test_live_manifest_resumes_partial_json_record(frontier,tmp_path):
    p=tmp_path/'live.jsonl'
    line=json.dumps({'url':ROOT+'Split/'})
    p.write_text(line[:-5])
    first=ingest(frontier,p)
    assert first['partial_line']['offset'] == 0 and first['errors'] == 0 and first['leads'] == 0
    assert ingest(frontier,p)['processed'] == 0
    with p.open('a') as fp:
        fp.write(line[-5:]+'\n')
    result=ingest(frontier,p)
    assert result['leads'] == 1 and result['errors'] == 0 and 'partial_line' not in result


def test_waiting_snapshot_holds_auto_discovered_task_but_another_child_can_run(frontier, tmp_path):
    from creeperman import optical_fetch

    target = ROOT + 'AmigaReport/'
    other = ROOT + 'Other/'
    body = b'<h1>Index of /amigaacs/AmigaReport/</h1><a href="notes.txt">notes</a>'
    p = tmp_path/'input.jsonl'
    p.write_text(json.dumps({'url': target, 'snapshot': 'child.html', 'body_sha256': hashlib.sha256(body).hexdigest()}))
    assert ingest(frontier,p)['pending_snapshots'] == 1
    with frontier.db:
        optical_catalog.register_lead(frontier,ROOT,snapshot=b'<h1>Index of /amigaacs/</h1><a href="AmigaReport/">AmigaReport</a><a href="Other/">Other</a>')

    calls = []
    def fetch(url):
        calls.append(url)
        assert url in ('http://cd.textfiles.com/robots.txt',other)
        return 404, {}, b''

    def tick(at):
        return optical_fetch.tick(frontier,fetch=fetch,user_agent='Tester',daily_budget=8,now=at)

    tick(1000)
    tick(1010)
    assert calls == ['http://cd.textfiles.com/robots.txt',other]
    assert not tick(1020)['attempted']
    assert frontier.db.execute('SELECT state FROM optical_tasks WHERE url=?',(target,)).fetchone()[0] == 'queued'
    (tmp_path/'child.html').write_bytes(body)
    assert ingest(frontier,p)['recovered'] == 1
    assert frontier.db.execute('SELECT count(*) FROM optical_snapshot_holds').fetchone()[0] == 0
    assert optical_catalog.process_saved(frontier, 4)['directories'] == 1
    assert dict(frontier.db.execute('SELECT url,state FROM optical_tasks'))[target] == 'expanded'


def test_replacement_does_not_resurrect_retired_missing_snapshot(frontier,tmp_path):
    from creeperman.optical_intake import retire_inputs
    a = ROOT+'Stale/'
    p=tmp_path/'watch.jsonl'
    p.write_text(json.dumps({'url':a,'snapshot':'late.html'}))
    ingest(frontier,p)
    (tmp_path/'late.html').write_bytes(LISTING)
    replacement=tmp_path/'next'
    replacement.write_text(f'{ROOT}A/\n{ROOT}B/\n')
    os.replace(replacement,p)
    first=ingest(frontier,p,limit=1)
    assert not first['complete'] and first['pending_snapshots'] == 1 and first['recovered'] == 0
    assert frontier.db.execute('SELECT url FROM optical_snapshot_holds').fetchone()[0] == a
    second=ingest(frontier,p,limit=1)
    assert second['complete'] and second['pending_snapshots'] == 0 and second['superseded'] == 1
    assert frontier.db.execute('SELECT count(*) FROM optical_tasks WHERE url=?',(a,)).fetchone()[0] == 0
    assert frontier.db.execute('SELECT count(*) FROM optical_snapshot_holds').fetchone()[0] == 0
    p.write_text(json.dumps({'url':a,'snapshot':'another.html'}))
    ingest(frontier,p)
    retire_inputs(frontier,[])
    assert frontier.db.execute('SELECT count(*) FROM optical_snapshot_holds').fetchone()[0] == 0


def test_missing_manifest_releases_hold_and_empty_file_can_become_envelope(frontier,tmp_path):
    p=tmp_path/'export'
    p.write_text(json.dumps({'url':ROOT, 'snapshot':'missing'}))
    assert ingest(frontier,p)['pending_snapshots'] == 1
    p.unlink()
    info=ingest(frontier,p)
    assert info['pending_snapshots'] == 0 and info['superseded'] == 1 and info['unavailable']
    p.write_bytes(b'')
    assert ingest(frontier,p)['complete']
    p.write_text(json.dumps({'roots':[ROOT+'A/',ROOT+'B/']},indent=2))
    assert ingest(frontier,p)['leads'] == 2
