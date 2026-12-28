"""Bound-volume and weekly issue identities for CPCW."""
from hashlib import sha256

import pytest

pytest.importorskip("bs4")
from creeperman.d140 import cpcw_calendar as cpcw, publication_calendar as calendar

ROOT = "https://"+cpcw.HOST+cpcw.BASE


def test_year_follows_observed_chinese_issue_numbers_only():
    body = """<title>电脑报 1999年合订本 — CPCW Archive</title>
        <h1>《电脑报》1999年合订本</h1><div class="outlook-list">"""
    for path, number in [("1", "一"), ("2", "一"), ("10", "十"), ("21", "廿一"),
                         ("31", "卅一"), ("41", "四一"), ("50", "五十"), ("51", "五一"), ("52", "五二")]:
        body += (f'<a class="outlook-item" href="{path}/index.html">'
                 f'<span class="outlook-item-title">1999年 第{number}期</span></a>')
    url = ROOT+"1999/index.html"
    rows, more = calendar.parse(url, (body+"</div>").encode())
    assert not rows
    assert more == [ROOT+f"1999/{i}/index.html" for i in [1, 10, 21, 31, 41, 50, 51]]
    assert not calendar.supports(ROOT+"2002/index.html")


@pytest.mark.parametrize("path,label,address,stamp,expected", [
    ("1996/03", "网络与通讯", "http://cpcw/1996/03/index.htm", "", "1996"),
    ("1997/18", "网络与通信", "http://cpcw/1997/18/index.htm", "", "1997"),
    ("1998/01", "第1期", "http://cpcw/1998/01/index.htm", "", "1998"),
    ("1999/1", "1999年 第一期", r"D:\CPCW\1999\1\index.htm", "1999年1月4日", "1999-01-04"),
    ("2001/04", "第4期", r"D:\CPCW\2001\04\index.htm", "", "2001"),
])
def test_article_is_selected_by_bound_issue_not_by_year_in_its_title(path, label, address, stamp, expected):
    page = f"""<title>{label} — 电脑报</title>
        <input readonly value="{address}"><h2 class="issue-title">{label}
        <span class="issue-date">{stamp}</span></h2><ul class="article-list">
        <li><a href="33.html">1998年十大优秀中文网站</a></li>
        <li><a href="34.html">打印机</a></li>
        <li><a href="../35.html">网站</a></li></ul>"""
    url = ROOT+path+"/index.html"
    rows, more = calendar.parse(url, page.encode())
    assert not more and len(rows) == 1
    assert rows[0]["url"] == ROOT+path+"/33.html"
    assert rows[0]["published"] == expected
    assert rows[0]["index_sha256"] == sha256(page.encode()).hexdigest()
    for bad in (page.replace(address, "foreign"), page.replace(label, "第7期"),
                page.replace('class="issue-date">', 'class="issue-date">1999年2月30日')):
        assert not calendar.parse(url, bad.encode())[0]


def test_feed_tracks_paid_issue_chain_and_ignores_known_continuation(tmp_path):
    pytest.importorskip("zstandard")
    from concurrent.futures import ThreadPoolExecutor
    from creeperman.d140 import directory_feed as feed
    from creeperman.d140.common import database, fingerprint
    from creeperman.d140.directory_attribution import admissions
    from d140_support import responses
    from test_d140_directory_feed import RULES
    from test_d140_directory_registry import approve, entry, pair
    from test_d140_directory_growth_feed import config
    from test_d140_discovery_strategy import catalogs

    _, _, hub = pair(tmp_path)
    approve(tmp_path/"registry.json", cpcw=entry(cpcw.HOST))
    index = ROOT+"index.html"
    volume = ROOT+"1997/index.html"
    issue = ROOT+"1997/18/index.html"
    pages = []
    for heading, ref, label in [("合订本 1992–2012", "1997", "1997年合订本"),
                                ("1997年", "18", "网络与通信")]:
        title = "电脑报"+(" " if ref == "18" else "")+heading
        pages.append(f"""<meta charset="utf-8"><title>{title} — CPCW Archive</title>
            <h1>《电脑报》{heading}</h1><div class="outlook-list">
            <a class="outlook-item" href="{ref}/index.html">
            <span class="outlook-item-title">{label}</span></a></div>""".encode())
    pages.append("""<meta charset="utf-8"><title>网络与通信 — 电脑报</title>
        <input readonly value="http://cpcw/1997/18/index.htm"><h2 class="issue-title">网络与通信</h2>
        <ul class="article-list"><li><a href="31271.html">在你的浏览器中加入网址</a></li></ul>""".encode())
    handoff = catalogs(tmp_path, dict(provider="cpcw", url=index, strategy="serial"))
    opts = dict(config(tmp_path/"profile.json"), catalogs=handoff)
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=opts, acquire=True,
                      opener=responses(*(r for page in pages for r in (RULES, (200, {}, page)))))
    with ThreadPoolExecutor(1) as pool:
        result = owner.once(pool)
    assert sum(result["created"].values()) == 1
    assert {i.url:feed.remaining_hops(i) for i in owner.indexes.values()} == {index:3, volume:2, issue:1}
    with database(hub.path) as db:
        edges = list(admissions(db))
        assert len(edges) == 3
        assert {e["index_sha256"] for e in edges} == {sha256(page).hexdigest() for page in pages}
    # The next run already knows the year URL. The valid top-level page
    # has no new entries and requires no review or network retry.
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=opts,
                      exclude=[volume], acquire=True, opener=responses())
    with ThreadPoolExecutor(1) as pool:
        owner.once(pool)
    assert not owner.problems and not owner.pending["learned-"+fingerprint(index)]
