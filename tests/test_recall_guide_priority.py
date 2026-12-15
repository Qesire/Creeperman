import pytest
from creeperman.recall_guide_priority import guide_order, guide_page, guide_title

@pytest.mark.parametrize('title', ['A GUIDE: programs', 'Catalog', 'Catalogue (1998)', 'Guidebook', 'handbook', 'User Manual'])
def test_title(title):
    assert guide_title(title)


def test_stable_order_and_binding():
    docs = [{'title': s} for s in ['manuals', 'web', 'directory','Full Handbook','catalog','guided']]
    rows = [(str(i),'lib','sha',i,2000,'2000-01-01',b'') for i in [5,4,1,3,0,2]]
    assert [x[3] for x in guide_order(rows, docs)] == [4,3,5,1,0,2]
    assert not any(map(guide_title, [None, ['guide'], 'cataloging', 'misguided', 'manuals']))


def test_ordinary_turns_and_retries():
    regular = [('other','url','ok')]*3
    build = lambda expr: 'safe/' + expr
    assert guide_page(regular[:2]+[('x','url','failed')],set(),build) is None
    first, link = guide_page(regular,set(),build)
    assert first == 'guide74-guide2000'
    assert guide_page(regular+[(first,link,'failed')]+regular[:2],set(),build) is None
    assert guide_page(regular,{link},build)[0] == 'guide74-services2000'
    seen = set()
    for _ in range(18):
        _, fresh = guide_page(regular,seen,build)
        assert fresh.startswith('safe/year:') and fresh not in seen
        seen.add(fresh)
    assert guide_page(regular,seen,build) is None
