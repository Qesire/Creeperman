from creeperman.recall_request_spacing import Interleave


def run(clock, start=0, count=40, stages=('metadata','ocr'), slots=20):
    for t in range(start, start+count):
        stage = stages[t%len(stages)]
        clock.started(stage,slots)
        clock.finished(stage,slots,True,t)


def test_cold_single_and_alternating():
    c=Interleave()
    assert c.spacing('ocr') == .280
    run(c,stages=('metadata',))
    assert c.spacing('ocr') == .280
    run(c,40)
    assert c.spacing('metadata') == .160
    assert c.spacing('ocr') == .280


def test_progressive_release():
    c=Interleave()
    run(c,count=7)
    assert c.level==0
    run(c,7,1)
    assert c.level==1
    for _ in range(20):
        c.finished('ocr',16,True,8)
        c.finished('metadata',16,True,8)
    assert c.level==1
    c.finished('ocr',16,True,11)
    assert c.level==2


def test_loss_and_recovery():
    c=Interleave()
    run(c)
    c.finished('metadata',20,False,40)
    assert c.level==2
    c.finished('metadata',20,False,41)
    assert c.level==0
    for _ in range(6):
        c.finished('metadata',20,True,42)
        c.finished('ocr',20,True,42)
    assert c.level==0
    run(c,50)
    assert c.level==3


def test_contraction_and_failures():
    c=Interleave()
    run(c)
    c.started('ocr',3)
    assert c.spacing('metadata')==.280
    run(c,40,30,slots=6)
    assert c.level==0
    for t in range(70,100):
        c.finished('metadata' if t%2 else 'ocr',16,t%4!=0,t)
        assert c.level==0

