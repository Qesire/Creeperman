from creeperman.recall_density import clustered, exploration_delay

def test_spelling_cloud_is_only_one_edition():
    rows=[dict(role='literal_web_address',edition='a',year=1998,
               hostname=f'www.direc{i}ory.sample.edu') for i in range(10)]
    original=[r.copy() for r in rows]
    extra=dict(rows[0], hostname='news.publications.net')
    assert clustered(rows+[extra])=={(1998,r['hostname']) for r in rows}
    assert not clustered(rows[:7]+[dict(r,year=1999) for r in rows[7:]])
    assert not clustered(rows[:7]+[dict(r,edition='b') for r in rows[7:]])
    assert not clustered(rows[:7]+[dict(r,support_only=True) for r in rows[7:]])
    assert not clustered(rows[:7]*3)
    assert not clustered([dict(r,role='sender_domain') for r in rows])
    assert rows==original

def test_delays():
    assert exploration_delay(43,0,0)==129
    assert exploration_delay(43,8,0)==0
    assert exploration_delay(12,0,2)==300
    assert exploration_delay(999,1,0)==480
