from creeperman.recall_crosscheck import group_witnesses, source_kind, witness


def row(family, name, sig):
    return witness(dict(year=2001, hostname='a.example', literal_url='http://a.example/',
                        sha256=sig*64, source_url='https://files.example/'+name, locator='record:1',
                        source_family=family, year_evidence_for_target=False))


def test_usemod_backups_never_corroborate_one_another():
    a=row('wikipedia_usemod_2001', 'august', 'a')
    b=row('wikipedia_usemod_2001', 'january', 'b')
    same=group_witnesses([a,b])
    assert same['artifacts']==1 and not same['cross'] and not same['same_url_cross']
    independent=row('Debian webwml historical website and directories', 'catalogue', 'c')
    checked=group_witnesses([a,b,independent])
    assert checked['artifacts']==2 and checked['same_url_cross']==['http://a.example/']
    assert all(not r['year_evidence_for_target'] for r in [a,b,independent])


def test_architecture_news_is_not_a_software_release():
    assert source_kind('NetBSD official ports archive')=='project_news'
    assert source_kind('ports package')=='software'
    assert source_kind('LinuxFocus English issue')=='publication'
    assert source_kind('FreeBSD/freebsd-doc historical website and directory')=='directory'
