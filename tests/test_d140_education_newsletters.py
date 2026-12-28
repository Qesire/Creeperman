"""Offline, minimal reproductions of the two real archive layouts."""
from unittest import TestCase

from bs4 import BeautifulSoup

from creeperman.d140.education_newsletters import parse

PG = "https://www.gutenbergnews.org"
PG_INDEX = PG + "/tags/newsletters/"
W = "https://www.wrightslaw.com/advoc/nwltr/"
W99 = W + "1999/newsletters_1999.htm"
W01 = W + "2001/newsletter_2001.htm"
W_TITLE = "November 9, 1999 (Vol. 2, No. 27)"
W_FILE = W + "1999/nl_1109.html"
PG_FILE = "/20010815/pg-weekly-newsletter-2001-08-15/"
PG_TITLE = "PG Weekly Newsletter (2001-08-15)"


def read(name, url, *links):
    page = BeautifulSoup("".join(links), "html.parser")
    return list(parse(name, page, url))


def link(href, text):
    return f'<a href="{href}">{text}</a>'


class EduSerialsTests(TestCase):
    def test_wright_relative_and_duplicate_link(self):
        result = read("wright", W99, link("nl_1109.html", W_TITLE), link(W_FILE, W_TITLE))
        self.assertEqual(result, [(W_FILE, "1999-11-09", "The Special Ed Advocate Newsletter — " + W_TITLE)])

    def test_wright_year_navigation_is_not_issued_as_news(self):
        result = read("wright", W99, link(W01, "2001"), link(W01, "Newsletters published in 2001"),
                      link(W99, "1999"), link(W + "2000/newsletter_2000.htm", "1999"),
                      link(W + "2002/2002.htm", "2002"))
        self.assertEqual(result, [(W01, None, "The Special Ed Advocate Newsletter Archives 2001")])

    def test_wright_real_title_variants(self):
        rows = read("wright", W99, link("nl_99_0106.html", "January&nbsp; 6, 1999 (Vol. II, No. 1)"),
                    link("nl_99_1217.html", "December 17, 1999 (Vol. 2, No.33)"))
        self.assertEqual([row[1] for row in rows], ["1999-01-06", "1999-12-17"])
        rows = read("wright", W01, link("nl_01_0215.htm", "February 15, 2001 (V, 4 No. 5)"),
                    link("nl_0416.htm", "April 16, 2001, (V. 4, No. 10)"))
        self.assertEqual([row[1] for row in rows], ["2001-02-15", "2001-04-16"])

    def test_wright_wrong_day_year_issue_or_volume(self):
        self.assertEqual(read("wright", W99,
                              link("nl_1108.html", W_TITLE), link("nl_98_1109.html", W_TITLE),
                              link("nl_1109.html", W_TITLE.replace("1999", "2001")),
                              link("nl_1109.html", W_TITLE.replace("Vol. 2", "Vol. 4")),
                              link("nl_1109.html", W_TITLE.replace("No. 27", "No. 0")),
                              link("nl_1109.html", W_TITLE.replace("November", "Unknown")),
                              link("nl_99_0229.htm", "February 29, 1999 (Vol. 2, No. 1)"),
                              link("nl_99_03030.htm", "March 3, 1999 (Vol. II, No. 7)"),
                              link("al_1109.html", "ALERT - November 9, 1999")), [])

    def test_wright_2000_two_digit_year_and_inconsistent_day(self):
        rows = read("wright", W + "2000/newsletter_2000.htm",
                    link("nl_00_0925.htm", "September 25, 2000 (V. 3, No. 31)"),
                    link("nl_00_0201.htm", "February 2, 2000, (V. 3, No. 4)"))
        self.assertEqual([row[1] for row in rows], ["2000-09-25"])

    def test_http_only_1998_links_are_not_upgraded(self):
        self.assertEqual(read("wright", W + "1998/newsletters_1998.htm",
                              link(W.replace("https:", "http:") + "1998/nl_98_1216.htm",
                                   "December 16, 1998 (Vol. I, No. 21)")), [])

    def test_pg_issue_types_and_versions_are_distinct(self):
        rows = read("pgnews", PG_INDEX,
                    link(PG_FILE, PG_TITLE), link(PG + PG_FILE, PG_TITLE),
                    link("/19961203/pg-monthly-newsletter-1996-12-03/", "PG Monthly Newsletter 1996-12-03"),
                    *(link(f"/20011128/pg-weekly-newsletter-2001-11-28-version-{i}/",
                           f"PG Weekly Newsletter: Version {i} (2001-11-28)") for i in [1, 2]),
                    link("/20010404/pg-monthly-newsletter-2001-04-04-part-1/",
                         "PG Monthly Newsletter: Part 1 (2001-04-04)"))
        self.assertEqual(rows[0], (PG + PG_FILE, "2001-08-15", PG_TITLE))
        self.assertEqual([r[1] for r in rows[1:]], ["1996-12-03", "2001-11-28", "2001-11-28", "2001-04-04"])

    def test_pg_invalid_url_title_meta_or_outside_window(self):
        wrong_meta = f'<li>{link(PG_FILE, PG_TITLE)} <span class="meta">2001-08-16</span></li>'
        self.assertEqual(read("pgnews", PG_INDEX, wrong_meta,
                              link(PG_FILE.replace("20010815", "20010814"), PG_TITLE),
                              link(PG_FILE.replace("08-15", "08-14"), PG_TITLE),
                              link(PG_FILE.replace("weekly", "monthly"), PG_TITLE),
                              link(PG_FILE, PG_TITLE.replace("Newsletter", "Other")),
                              link(PG_FILE, PG_TITLE.replace("15", "16")),
                              link("/20020402/pg-weekly-newsletter-2002-04-02/", "PG Weekly Newsletter (2002-04-02)"),
                              link("/20010229/pg-weekly-newsletter-2001-02-29/", "PG Weekly Newsletter (2001-02-29)"),
                              link("/19960721/pg-monthly-newsletter-1996-07/", "PG Monthly Newsletter 1996-07")), [])

    def test_forbidden_targets_and_untrusted_indexes(self):
        for name, index, issue, title in [("wright", W99, W_FILE, W_TITLE),
                                          ("pgnews", PG_INDEX, PG + PG_FILE, PG_TITLE)]:
            with self.subTest(name=name):
                self.assertEqual(read(name, index,
                                      link(issue.replace("https:", "http:"), title),
                                      link(issue.replace("www.", "cdn."), title),
                                      link(issue.replace("www.", "user@www."), title),
                                      link(issue + "#", title), link(issue + "?tracking=1", title),
                                      link("https://[bad/" + issue, title)), [])
                self.assertEqual(read("unknown", index, link(issue, title)), [])
                self.assertEqual(read(name, index.replace("www.", "other."), link(issue, title)), [])
                self.assertEqual(read(name, issue, link(issue, title)), [])
