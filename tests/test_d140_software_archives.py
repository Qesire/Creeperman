"""Small offline cases representing the three historical publisher formats."""
from unittest import TestCase

from bs4 import BeautifulSoup
from creeperman.d140.software_archives import parse

VEC = "https://www.vector.co.jp/magazine/softnews/"
UTIL = VEC+"backnum/past_year/2001/win_util.html"
OS = "https://www.osnews.com/story/"
SEPT = OS+"date/2001/09/"
MAC = "https://www.macrumors.com/"
DEC = MAC+"archive/2001/12/"
V_HEAD = ('<head><title>Vector： 新着ソフトレビュー 公開記事一覧 ユーティリティ（Windows）</title></head>'
          '<font><a href="/magazine/softnews/backnum/win_util.html">ユーティリティ（Windows）</a> &gt; 2001年</font>')
V_ROW = '<li><b><a href="../../../011107/n0111074.html">Utility</a></b>：説明<font>（01.11.07）</font>'
O_HEAD = '<head><title>September – 2001 – OSnews</title></head><h1>Monthly Archive:: September 2001</h1>'
O_ROW = ('<article><header><h2 itemprop="headline"><a href="'+OS+'129/os-update/" title="OS update">'
         'OS update</a></h2><span itemprop="datePublished">2001-09-29</span></header></article>')
M_TITLE = 'MacRumors Story Archive - December 2001'
M_HEAD = f'<head><title>{M_TITLE}</title></head><h1>{M_TITLE}</h1>'
M_ROW = (f'<main><ul><li><h5><a href="{MAC}2001/12/31/this-one-is-big/">'
         '<span aria-hidden="true">•</span> This One is Big</a></h5>'
         '<div>Monday December 31, 2001 9:56 am PST by Arnold Kim</div></li></ul></main>')


def read(name, url, body):
    return list(parse(name, BeautifulSoup(body, "html.parser"), url))


class SerialReviewsTests(TestCase):
    def test_vector_unclosed_elements_and_printed_dates(self):
        second = V_ROW.replace("011107", "011201").replace("01.11.07", "01.12.01").replace("Utility", "Other")
        result = read("vectorjp", UTIL, V_HEAD + V_ROW.replace("</b>", "") + second)
        self.assertEqual(result, [(VEC+"011107/n0111074.html", "2001-11-07", "Utility"),
                                  (VEC+"011201/n0112014.html", "2001-12-01", "Other")])

    def test_vector_no_date_borrowing_or_guessing(self):
        for bad in [V_ROW.replace("01.11.07", "01.05.09"), V_ROW.replace("n011107", "n010101"),
                    V_ROW.replace("011107", "010229").replace("01.11.07", "01.02.29"),
                    V_ROW.replace("011107", "001107").replace("01.11.07", "00.11.07"),
                    V_ROW.replace("../../../", "//foreign.test/"), V_ROW.split("<font>")[0]]:
            self.assertEqual(read("vectorjp", UTIL, V_HEAD + bad), [])
        for bad in [V_HEAD.replace("2001年", "2000年"), V_HEAD.replace("win_util", "win_game")]:
            self.assertEqual(read("vectorjp", UTIL, bad + V_ROW), [])

    def test_osnews_issue_and_page_titles(self):
        self.assertEqual(read("osnews", SEPT, O_HEAD+O_ROW), [(OS+"129/os-update/", "2001-09-29", "OS update")])
        second = O_HEAD.replace("OSnews", "OSnews - Page 2")
        self.assertEqual(read("osnews", SEPT+"page/2/", second+O_ROW), read("osnews", SEPT, O_HEAD+O_ROW))
        self.assertEqual(read("osnews", SEPT+"page/3/", second+O_ROW), [])

    def test_osnews_italic_series_must_match_printed_prefix(self):
        row = O_ROW.replace('title="OS update"', 'title="&lt;I&gt;Series:&lt;/I&gt; OS update"')
        row = row.replace(">OS update</a>", "><i>Series:</i> OS update</a>")
        self.assertEqual(read("osnews", SEPT, O_HEAD+row)[0][2], "Series: OS update")
        self.assertEqual(read("osnews", SEPT, O_HEAD+row.replace("<i>Series:", "<i>Other:")), [])

    def test_osnews_dates_and_ambiguous_records(self):
        for bad in [O_ROW.replace("09-29", "09-31"), O_ROW.replace("09-29", "10-01"),
                    O_ROW.replace('title="OS update"', 'title="Something else"'),
                    O_ROW.replace("</header>", '<span itemprop="datePublished">2001-09-28</span></header>')]:
            self.assertEqual(read("osnews", SEPT, O_HEAD+bad), [])
        self.assertEqual(read("osnews", SEPT, O_HEAD+O_ROW+O_ROW.replace("09-29", "09-28")), [])
        self.assertEqual(len(read("osnews", SEPT, O_HEAD+O_ROW*2)), 1)

    def test_osnews_pagination_and_month_selector_are_not_originals(self):
        links = (f'<div class="pagination"><a href="{SEPT}page/2/">2</a><a href="{SEPT}page/4/">3</a></div>'
                 f'<select name="archive-dropdown"><option value="{OS}date/2001/12/">December 2001 &nbsp;(110)</option>'
                 f'<option value="{OS}date/2001/11/">October 2001 (114)</option>'
                 f'<option value="{OS}date/2002/01/">January 2002 (120)</option></select>')
        result = read("osnews", SEPT, O_HEAD+links)
        self.assertEqual([(url, stamp) for url, stamp, _ in result], [(SEPT+"page/2/", None), (OS+"date/2001/12/", None)])

    def test_macrumors_byline_and_svg_titles(self):
        body = M_HEAD+'<svg><title>icon</title></svg>'+M_ROW
        self.assertEqual(read("macrumors", DEC, body),
                         [(MAC+"2001/12/31/this-one-is-big/", "2001-12-31", "This One is Big")])
        for bad in [body.replace("Monday", "Tuesday"), body.replace("December 31", "December 30"),
                    body.replace("/12/31/", "/12/30/"), body.replace("/12/31/", "/11/31/")]:
            self.assertEqual(read("macrumors", DEC, bad), [])

    def test_foreign_protocols_titles_and_target_variants(self):
        for name, url, head, row in [("osnews", SEPT, O_HEAD, O_ROW), ("macrumors", DEC, M_HEAD, M_ROW)]:
            for bad in [row.replace("https:", "http:"), row.replace("www.", "evil."),
                        row.replace("www.", "x@www."), row.replace('/">', '/?id=1">').replace('/" title', '/#f" title')]:
                self.assertEqual(read(name, url, head+bad), [])
            self.assertEqual(read(name, url, head.replace("2001","1999")+row), [])

    def test_scope_guard(self):
        for name, url, body in [("osnews", SEPT, O_HEAD+O_ROW), ("vectorjp", UTIL, V_HEAD+V_ROW),
                                ("macrumors", DEC, M_HEAD+M_ROW)]:
            for changed in [url.replace("https:", "http:"), url+"?x", url.replace("2001", "2002"),
                            url.replace("www.", "mirror."), url.replace("www.", "user@www.")]:
                self.assertEqual(read(name, changed, body), [])
            for tag in ['<base href="/">', '<link rel="canonical" href="https://other.test/">',
                        '<head><title>Another</title></head>']:
                self.assertEqual(read(name, url, tag+body), [])
            self.assertEqual(read("other", url, body), [])
