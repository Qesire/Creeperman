import sqlite3

from creeperman.d140 import directory_fresh as fresh, directory_outcomes as outcomes


def test_all_receipts_and_paid_work_are_attributed_once():
    db = sqlite3.connect(":memory:")
    db.executescript("""
        CREATE TABLE tasks(task_id,enqueued);
        CREATE TABLE attempts(task_id,attempt_id,issued,reported,requests,bytes,outcome,late,unknown,expires);
        CREATE TABLE document_receipts(task_id,attempt_id,bytes,binding);
        INSERT INTO tasks VALUES('key', 3598);
        INSERT INTO attempts VALUES('key','a',3599,3600,1,10,'failed',0,0,3700);
        INSERT INTO attempts VALUES('key','b',3601,3603,2,40,'complete',0,0,3700);
        INSERT INTO document_receipts VALUES('key','b',40,'{"url":"https://a.com/"}');
    """)
    rows = [dict(at=1,engine="connected",count=1),dict(at=100,engine="wiby",count=3),
            dict(at=3600,engine="mwmbl",count=0)]
    a, b = {"url":"https://a.com/"}, {"url":"https://b.com/"}
    first, cards, stats, _ = outcomes.card_totals(
        [(0,rows[0],[a]), (1,rows[1],[a,b,b]), (2,rows[2],[])],set(),lambda x:x,{1})
    assert first["a.com"] == (1,0,"connected")
    assert list(cards) == [1] and stats["1"]["new_domains"] == 1 and stats["1"]["duplicate_urls"] == 2
    credits = [dict(domain="a.com",engine="connected",search=1,found=1,published=3605,weight="0.2")]
    timeline = fresh.windows(credits,0,7200)
    hours = timeline["hours"]
    outcomes.activity(hours,rows,stats,{"key":dict(url=a["url"],search=1)},db,credits,{"wiby","mwmbl"},7200)
    assert stats["1"]["unattended_net_eed"] == "0"
    assert hours[0]["tasks"]["claimed"] == 1 and hours[0]["tasks"]["delivered"] == 0
    assert hours[1]["tasks"]["delivered"] == hours[1]["tasks"]["retries"] == 1
    assert hours[0]["transferred_out_eed"] == hours[1]["delayed"]["net_eed"] == "0.2"
    assert hours[1]["channels"]["mwmbl"]["duplicate_rate"] is None
    assert not timeline["automatic_streak"] and stats["1"]["total_requests"] == 3


def test_independent_holds_do_not_double_count():
    union = outcomes.quarantine([["x.org",1998,"0.5",1,10,"unbound"]],
        [dict(host="x.org",year=1998,reason="moved")],
        [dict(host="x.org",year=1999,reason="moved")])
    assert len(union)==2 and union[0]["reasons"]==["moved","unbound"]


def test_delayed_credit_is_a_real_receipt_but_not_same_hour_reward():
    from contextlib import closing
    rows=[dict(at=300,engine="wiby",count=1)]
    _,_,stats,_=outcomes.card_totals([(0,rows[0],[dict(url="https://a.org/")])],set(),lambda h:h,set())
    credits=[dict(domain="a.org",engine="wiby",search=0,found=300,published=p,weight=w)
             for p,w in [(3699,"0.2"),(3700,"0.3")]]
    timeline=fresh.windows(credits,100,7300)
    with closing(sqlite3.connect(":memory:")) as db:
        outcomes.activity(timeline["hours"],rows,stats,{},db,credits,{"wiby"},7300)
    assert stats["0"]["unattended_net_eed"]=="0.5"
    assert stats["0"]["same_hour_net_eed"]=="0.2"
    assert stats["0"]["delayed_net_eed"]=="0.3"
    assert timeline["hours"][0]["transferred_out_eed"]=="0.3"
    assert timeline["automatic_streak"]==0


def test_null_adaptive_limits_still_respect_provider_hint():
    db = sqlite3.connect(":memory:")
    db.executescript("""
        CREATE TABLE tasks(task_id,state,not_before,requests_max,bytes_max,provider);
        CREATE TABLE providers(provider,policy,window,requests,bytes,next_epoch,busy_until);
        CREATE TABLE attempts(task_id);
        CREATE TABLE provider_allowance(provider,remaining,reset_at,updated);
        INSERT INTO tasks VALUES('key','READY',0,3,10,'site');
        INSERT INTO providers VALUES('site','{"window_seconds":60,"adaptive":{},"requests":null,"bytes":null}',1,40,90,0,0);
        INSERT INTO provider_allowance VALUES('site',1,90,61);
    """)
    assert fresh.delivery(db,["key"],75,60)["blocked"] == {"requests":1}
    assert fresh.delivery(db,["key"],91,60)["origin_ready"] == 1



def test_clock_sleep_respects_exhausted_second_engine(tmp_path):
    import json
    from creeperman.d140.directory_station import next_search_delay
    limits={"wiby":{"next":124},"mwmbl":{"next":101,"month":"1970-01","count":900}}
    (tmp_path/"engines.json").write_text(json.dumps(limits))
    assert next_search_delay(tmp_path,103,27)==21
    assert next_search_delay(tmp_path,130,27)==3
