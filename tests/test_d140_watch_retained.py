import copy
import pytest

from creeperman.d140 import watch_retained as checks,watch_periods as periods

URL="https://internet.watch.impress.co.jp/www/wtoday/backno/1999/0720/index.htm"
TITLE="Test links"
HOST="photos.example.org"
ADDRESS="http://"+HOST+"/"
STAMP="－1999年7月20日－"


def data(charset):
    source=dict(source_url=URL,origin_family="watchday",source_id="watch-123",
        contract="directory-watchday-v1",task_id="job",provider="p",input=dict(sha256="b"*64),
        options=dict(charset=charset))
    manifest=dict(task_id="job",binding=dict(input=source["input"]),attempt_id="daily")
    item=dict(url=URL,year=1999,index_sha256="a"*64,index=periods.PAGES["watchreview1999"],
              title=TITLE,position=[1,5])
    proof=dict(url=item["index"],sha256="a"*64,provider="p",attempt_id="index")
    fields=dict(original_url=ADDRESS,raw_reference=ADDRESS,hostname=HOST,source_id=source["source_id"],
                locator="document",origin_family="watchday",source_original_url=URL,
                observed_year=None,year_evidence_for_target=False)
    a=dict(fields,reference_role="navigation",kind="html_reference",position=[2,32],anchor_text=ADDRESS)
    label=(STAMP+" "+TITLE).encode().decode(charset,"replace")
    r=dict(fields,reference_role="visible_text",kind="text_url",line_context=ADDRESS,
           context=label+"\n"+ADDRESS,position=["visible_character",89],
           extraction=dict(channel="html_visible_text",status="accepted",text_nodes=[dict(html_position=[2,68])]))
    return source,manifest,[dict(record_type="observation",record=v) for v in (a,r)],(item,proof)


@pytest.mark.parametrize("charset",["utf-8","cp932"])
def test_no_get_requires_two_channels_and_editorial_date(charset):
    args=data(charset)
    before=copy.deepcopy(args)
    result,=checks.entries(*args)
    assert result["year"]==1999 and result["selector"]["hostname"]==HOST
    assert result["witness"]["edition"]=="1999-07-20"
    assert args==before
    if charset=="cp932":
        wrong=copy.deepcopy(args)
        wrong[0]["options"].clear()
        assert not checks.entries(*wrong)
    for key,value in [("original_url",ADDRESS+"moved"),("line_context","elsewhere"),("context",ADDRESS),
                      ("context",args[2][1]["record"]["context"].replace("1999","1998")),
                      ("context",args[2][1]["record"]["context"].replace(TITLE,"Advertisement")),
                      ("observed_year",1999),("reference_role","navigation")]:
        wrong=copy.deepcopy(args)
        wrong[2][1]["record"][key]=value
        assert not checks.entries(*wrong)
    bad=copy.deepcopy(args)
    bad[2].append(bad[2][0])
    assert not checks.entries(*bad)
    args[-1][1]["sha256"]="c"*64
    with pytest.raises(ValueError):
        checks.entries(*args)
