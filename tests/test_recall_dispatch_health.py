from creeperman import recall_dispatch_health as hd
import pytest

FULL = (hd.DISK_MIN_67, hd.MEMORY_MIN_67)
LOW = (FULL[0]-1, FULL[1])


def test_equal_limits_are_allowed():
    assert hd.preclaim67(FULL, 0, 0, 0) == ''
    assert hd.preclaim67(LOW, 0, 0, 0) == 'disk'
    assert hd.preclaim67((FULL[0], FULL[1]-1), 0, 0, 0) == 'memory'


@pytest.mark.parametrize('outbox', [(1,0,0),(0,1,0),(0,0,1)])
def test_preserve_replay_and_held_work(outbox):
    assert hd.preclaim67(LOW, *outbox) == ''


def test_empty_is_not_progress():
    claim = dict(state='complete', claimed=6, result=dict(attempted=0, success=0),
                 transport=dict(requests=0))
    old = hd.dispatch_result67(claim, [(4163*2**20, 230*2**20)])
    assert old['state'] == 'no_attempt'
    assert old['health67']['reason'] == 'unconfirmed'
    assert old['health67']['disk_margin_mib'] == 67 and not old['health67']['low']
    assert claim['state'] == 'complete'
    real = hd.dispatch_result67(claim, [FULL, LOW, FULL])
    assert real['health67']['low'] == 'disk'
    assert real['health67']['reason'] == 'unconfirmed'
    claim['result']['hold'] = 'provider_stop'
    assert hd.dispatch_result67(claim, [LOW])['health67']['reason'] == 'provider_stop'


@pytest.mark.parametrize('report,state', [
    ({'state':'busy'},'busy'),
    ({'state':'legacy_active'},'legacy_active'),
    ({'state':'complete','claimed':6,'transport':{'requests':0},'result':{'attempted':1}},'no_request'),
    ({'state':'complete','claimed':6,'transport':{'requests':18},'result':{'attempted':6}},'complete'),
    ({'state':'complete','claimed':6},'incomplete_telemetry'),
    ({'state':'complete','claimed':6,'transport':{'requests':2},'result':{'attempted':0}},'no_commit_attempt')])
def test_classification(report,state):
    assert hd.dispatch_result67(report, [FULL])['state'] == state
