"""Synthetic archive calendars and announcements. No external services are used."""
import hashlib
from urllib.parse import urljoin

import pytest

from creeperman.d140.resource_archives import HOPS, ROOTS, category, parse


def anchor(href, label):
    return f'<a href="{href}">{label}</a>'


def archive(title, rows):
    return f"<title>{title}</title>\n{rows}".encode()


@pytest.mark.parametrize("name,title,path,label,bad_path", [
    ("linguist", "The LINGUIST Archives", "1996-January/date.html", "[ Date ]", "1995-January/date.html"),
    ("freebsd", "The freebsd-announce Archives", "2001-May/date.html", "[ Date ]", "2002-May/date.html"),
    ("gnome", "The gnome-announce-list Archives", "1999-July/date.html", "Jul", "1999-Jul/date.html"),
    ("nettime", "&lt;nettime&gt; archives", "nettime-fr-9911/threads.html", "Nov", "nettime-fr-9511/threads.html"),
    ("cygpress", "The Cygwin Project mailing list archives", "1999-07/", "July, 1999", "1999-13/"),
    ("webaccess", "W3C Public mailing list archives", "/Archives/Public/www-html/", "www-html",
     "/Archives/Public/www-talk/"),
    ("humanist", "Index of /archives/Virginia/", "v09/", "v09/", "v08/"),
])
def test_root_only_follows_visible_exact_calendar_anchors(name, title, path, label, bad_path):
    url = ROOTS[name]
    good = anchor(path, label)
    rows = (anchor(bad_path, label) + anchor(path, "Next") + anchor("../" + path, label)
            + anchor("//foreign.example/" + path, label) + anchor(path + "?next=2", label)
            + good + good)
    assert parse(name, url, archive(title, rows)) == ([urljoin(url, path)], [])
    assert HOPS[name] == (3 if name in ("humanist", "webaccess") else 2)
    with pytest.raises(ValueError):
        parse(name, url, archive("404 Page not found", good))


def test_webaccess_year_and_period_belong_to_the_selected_list():
    url = ROOTS["webaccess"] + "w3c-wai-ig/"
    title = "w3c-wai-ig@w3.org Mail Archives"
    rows = "".join(anchor(href, text) for href, text in [
        ("1999OctDec/", "October to December 1999"), ("1999OctDec/", "October to December 1999"),
        ("1999DecOct/", "December to October 1999"), ("1999OctOct/", "October to October 1999"),
        ("1999Foo/", "October 1999"), ("1999Nov/", "December 1999"), ("1998Jun/", "June 1999"),
        ("2002Jan/", "January 2002"), ("../www-html/1999May/", "May 1999"), ("2001Dec/", "December 2001"),
    ])
    assert parse("webaccess", url, archive(title, rows)) == ([url + "1999OctDec/", url + "2001Dec/"], [])
    with pytest.raises(ValueError):
        parse("webaccess", url, archive("www-talk@w3.org Mail Archives", rows))


@pytest.mark.parametrize("name,path,title,href,year", [
    ("linguist", "1996-January/date.html", "The LINGUIST January 1996 Archive by date", "123456.html", 1996),
    ("freebsd", "1999-May/date.html", "The freebsd-announce May 1999 Archive by date", "012345.html", 1999),
    ("gnome", "2000-September/date.html", "gnome-announce-list 2000-September Archive by Date", "msg01234.html", 2000),
    ("nettime", "nettime-l-9903/threads.html", "nettime-l Mar 99", "msg00007.html", 1999),
    ("nettime", "nettime-fr-0001/threads.html", "nettime-fr Jan 00", "msg00007.html", 2000),
    ("webaccess", "www-talk/2001Dec/", "www-talk@w3.org from December 2001: by date", "0005.html", 2001),
    ("webaccess", "w3c-wai-ig/1999OctDec/", "w3c-wai-ig@w3.org from October to December 1999: by date",
     "0008.html", 1999),
    ("cygpress", "1999-07/", "cygwin archive, date index for July, 1999", "msg00199.html", 1999),
    ("debpress", "threads.html", "debian-announce 1999 by thread", "msg00002.html", 1999),
])
def test_issue_keeps_exact_evidence_and_rejects_external_or_wrong_message_paths(name, path, title, href, year):
    url = urljoin(ROOTS[name], path)
    lead = anchor(href, "Web directory")
    rows = lead + lead + "".join(anchor(bad, "New resources") for bad in (
        "https://elsewhere.example/" + href, "//elsewhere.example/" + href, "../" + href,
        href + "?ref=1", href + "#reply", "0" + href, href.replace(".html", ".zip"),
    ))
    body = archive(title, rows)
    children, (item,) = parse(name, url, body)
    assert not children
    assert item == dict(index=url, index_sha256=hashlib.sha256(body).hexdigest(), position=[2, 0],
                        href=href, title="Web directory", url=urljoin(url, href), year=year, rank=2)
    assert category(name, item["url"]) == ("announcements", "global")
    assert category(name, "https://elsewhere.example/" + href) is None
    with pytest.raises(ValueError):
        parse(name, "https://elsewhere.example/" + path, body)
    with pytest.raises(ValueError):
        parse(name, url, b'<base href="https://elsewhere.example/">' + body)


@pytest.mark.parametrize("name,path,title", [
    ("linguist", "1999-April/date.html", "The LINGUIST May 1999 Archive by date"),
    ("linguist", "1995-April/date.html", "The LINGUIST April 1995 Archive by date"),
    ("freebsd", "1999-May/date.html", "The freebsd-announce May 2000 Archive by date"),
    ("gnome", "1999-July/date.html", "gnome-announce-list 1999-June Archive by Date"),
    ("nettime", "nettime-fr-9911/threads.html", "nettime-fr Nov 98"),
    ("nettime", "nettime-l-0000/threads.html", "nettime-l Dec 00"),
    ("nettime", "nettime-l-0201/threads.html", "nettime-l Jan 02"),
    ("webaccess", "www-talk/1999OctDec/", "www-talk@w3.org from October to November 1999: by date"),
    ("webaccess", "www-html/1999Jan/", "www-talk@w3.org from January 1999: by date"),
    ("webaccess", "unrelated/1999Jan/", "unrelated@w3.org from January 1999: by date"),
    ("cygpress", "1999-07/", "cygwin archive, date index for July, 1998"),
    ("debpress", "threads.html", "debian-announce 2000 by thread"),
    ("humanist", "v12/date.html", "Humanist.Archives.Vol.13 by date"),
    ("humanist", "v16/date.html", "Humanist.Archives.Vol.16 by date"),
])
def test_wrong_publication_issue_calendar_or_volume_is_not_a_successful_empty_index(name, path, title):
    with pytest.raises(ValueError):
        parse(name, urljoin(ROOTS[name], path), archive(title, anchor("0000.html", "Web resources")))


def test_humanist_volume_only_follows_the_observed_date_sort():
    url = ROOTS["humanist"] + "v12/"
    rows = (anchor("date.html#start", "[ date ]") + anchor("date.html", "Date")
            + anchor("subject.html", "[ date ]") + anchor("../v11/date.html", "Date")
            + anchor("date.html#end", "Date"))
    assert parse("humanist", url, archive("Humanist.Archives.Vol.12 by thread", rows)) == ([url + "date.html"], [])
    with pytest.raises(ValueError):
        parse("humanist", url, archive("Humanist.Archives.Vol.11 by thread", rows))


def humanist_row(number, stamp):
    return (f'<li><a href="{number:04d}.html"><strong>Digital library</strong></a>'
            f'&nbsp;<a name="{number}"><em>Author</em></a>&nbsp;<em>{stamp}</em>')


@pytest.mark.parametrize("volume,dates,expected", [
    (9, ["Sun May 07 1995", "Fri Jan 05 1996", "Tue Jan 07 1997"], [1996]),
    (13, ["Fri May 07 1999", "Sat Jan 01 2000", "Mon Jan 01 2001"], [1999, 2000]),
    (15, ["Sun May 07 2000", "Mon May 07 2001", "Tue Jan 01 2002"], [2001]),
])
def test_humanist_date_must_belong_to_the_same_row_volume_and_historical_window(volume, dates, expected):
    url = ROOTS["humanist"] + f"v{volume:02d}/date.html"
    rows = humanist_row(0, "") + "".join(humanist_row(i, dt + " - 06:29:05 CUT") for i, dt in enumerate(dates, 1))
    body = archive(f"Humanist.Archives.Vol.{volume:02d}: By Date", "<ul>" + rows + "</ul>")
    children, items = parse("humanist", url, body)
    assert not children and [row["year"] for row in items] == expected
    assert all(row["href"] != "0000.html" for row in items)


def test_humanist_volume_dates_and_author_names_cannot_date_undated_rows():
    url = ROOTS["humanist"] + "v12/date.html"
    rows = """<p>Starting: Thu 07 May 1998 - 18:37:05 EDT<br>Ending: Thu 06 May 1999 - 14:29:39 EDT</p>
<ul><li> <a href="0000.html"><b>Online journals</b></a> <a name="0"><i>Author</i></a>
<li> <a href="0001.html"><b>Bibliographies</b></a> <a name="1"><i>Author</i></a></ul>"""
    assert parse("humanist", url, archive("Humanist.Archives.Vol.12 by date", rows)) == ([], [])


@pytest.mark.parametrize("bad", [
    '<li>  <a href="0001.html"><b>Digital library</b> 1999 - 07:35:41 </a>',
    humanist_row(1, "").replace("Author", "1999 - 07:35:41"),
    humanist_row(1, "Fri May 07 1999 - 24:00:00 CUT"),
    humanist_row(1, "Fri May 07 1999 - 23:60:00 CUT"),
    humanist_row(1, "Fri May 07 1999 - 23:59:60 CUT"),
    humanist_row(1, "Fri May 07 1999 - 99:90:99 CUT"),
    humanist_row(1, "1999 - 07:35:41 CUT / 2000 - 15:51:23 EDT"),
    '<li><a href="0001.html">Web resources</a><a href="0002.html">Web sites</a> 1999 - 07:35:41',
    '<li><a href="0001.html">Web resources</a><a href="0002.html">Lunch</a> 1999 - 07:35:41',
    '<li><a href="0001.html">Web resources</a></li> 1999 - 07:35:41',
])
def test_humanist_rejects_timestamps_in_anchors_invalid_clocks_and_ambiguous_rows(bad):
    url = ROOTS["humanist"] + "v13/date.html"
    good = humanist_row(3, "(Fri May 07 1999 - 23:59:59 CUT)")
    body = archive("Humanist.Archives.Vol.13: By Date", "<ul>" + bad + good + "</ul>")
    _, items = parse("humanist", url, body)
    assert [(i["href"], i["year"]) for i in items] == [("0003.html", 1999)]


def test_humanist_printed_stamp_after_the_author_wins_over_a_date_in_the_subject():
    url = ROOTS["humanist"] + "v13/date.html"
    row = humanist_row(1, "(Sat Jan 01 2000 - 00:00:00 CUT)").replace(
        "Digital library", "Web resources for 1999 - 10:30:00").replace("<li>", "<li> ")
    _, (item,) = parse("humanist", url, archive("Humanist.Archives.Vol.13: By Date", row))
    assert item["year"] == 2000


def test_linguist_editorial_subjects_and_unrelated_conversations():
    url = ROOTS["linguist"] + "1999-April/date.html"
    rows = (anchor("000015.html", "FYI: New edition") + anchor("000016.html", "Re: Travel plans")
            + anchor("000017.html", "Calls: Digital corpora") + anchor("000018.html", "Calls: Remove me"))
    _, items = parse("linguist", url, archive("The LINGUIST April 1999 Archive by date", rows))
    assert [(i["rank"], i["href"]) for i in items] == [(2, "000017.html"), (1, "000015.html")]


def test_latin1_multilingual_resources_outrank_announcements_and_noise_is_suppressed():
    url = ROOTS["nettime"] + "nettime-fr-9911/threads.html"
    labels = ["Call for proposals", "Liens sélectionnés", "Unsubscribe from web announcements", "Spam links",
              "Off topic", "Nuevo sitio", "Security advisory for websites", "Out of office: links"]
    rows = "".join(anchor(f"msg{i:05d}.html", text) for i, text in enumerate(labels))
    body = ("<title>nettime-fr Nov 99</title>" + rows).encode("latin1")
    _, items = parse("nettime", url, body)
    assert [(i["title"], i["rank"]) for i in items] == [(labels[1], 2), (labels[5], 2), (labels[0], 1)]
    assert all(i["index_sha256"] == hashlib.sha256(body).hexdigest() for i in items)


def test_release_list_fallback_and_disabled_or_unverified_links():
    url = ROOTS["debpress"]
    assert HOPS["debpress"] == 1
    unsafe = anchor("msg00001.html", "Website")
    rows = (f"<footer>{unsafe}</footer><div hidden>{unsafe}</div><span class=advert>{unsafe}</span>"
            + unsafe.replace("href=", "onmouseover='x' href=") + unsafe.replace("href=", "ping='//x' href=")
            + anchor("msg00002.html", "Policy changes") + anchor("msg00003.html", "Web resources")
            + unsafe.replace("</a>", ""))
    _, items = parse("debpress", url, archive("debian-announce 1999 by thread", rows))
    assert [(i["rank"], i["href"]) for i in items] == [(2, "msg00003.html"), (1, "msg00002.html")]


@pytest.mark.parametrize("name,publication", [
    ("beowulf", "Beowulf"), ("sambalist", "samba"), ("rstats", "R-help"),
    ("rnews", "R-announce"), ("grass", "grass-user"),
])
def test_publication_archive_resolution_uses_only_dated_and_witnessed_periods(name, publication):
    from creeperman.d140 import resource_archives

    root = ROOTS[name]
    path = "1999/date.html" if name == "rnews" else "1999-January/date.html"
    period = "1999" if name == "rnews" else "January 1999"
    title = f"The {publication} Archives"
    body = archive(title, anchor(path, "[ Date ]") + anchor("1995/date.html", "[ Date ]"))
    assert parse(name, root, body) == ([root + path], [])
    assert resource_archives.learned(root, root, body) == ([], [root + path])
    page = archive(f"The {publication} {period} Archive by date", anchor("000123.html", "Online resources"))
    _, (row,) = parse(name, root + path, page)
    assert row["year"] == 1999 and resource_archives.learned(root, root + path, page) == ([row], [])
    with pytest.raises(ValueError):
        resource_archives.learned(root, root + path, page.replace(b"1999", b"1998"))
    with pytest.raises(ValueError):
        resource_archives.learned(root, root + "../" + path, page)


def test_italian_calendar_ties_the_translated_label_and_title_to_the_same_list_and_month():
    from creeperman.d140.resource_archives import learned

    root = "https://lists.example.org/pipermail/lug/"
    path = "2001-December/date.html"
    links = (anchor(path, "[ Data ]") + anchor("2002-January/date.html", "[ Data ]")
             + anchor("1999-April/date.html", "[ Date ]") + anchor("../1999/date.html", "[ Data ]"))
    assert learned(root, root, archive("Gli archivi di LUG", links)) == ([], [root + path])
    messages = (anchor("000001.html", "Conferenza") + anchor("000002.html", "Sito della città")
                + anchor("000003.html", "Annuncio") + anchor("000004.html", "Saluti"))
    page = archive("The lug 2001-December Archive by Date", messages).decode().encode("latin1")
    items, following = learned(root, root + path, page)
    assert not following and [i["href"] for i in items] == ["000002.html", "000001.html", "000003.html"]
    assert all(i["index_sha256"] == hashlib.sha256(page).hexdigest() and i["year"] == 2001 for i in items)
    for bad in [b"other 2001-December", b"lug 2001-January", b"lug 2000-December"]:
        with pytest.raises(ValueError, match="wrong list date"):
            learned(root, root + path, page.replace(b"lug 2001-December", bad))


def test_list_intro_requires_explicit_public_same_service_and_list_archive():
    from creeperman.d140.resource_archives import learned, listinfo

    origin = "https://lists.example.org"
    root = origin + "/cgi-bin/mailman/listinfo/web-news/"
    path = "/pipermail/web-news/"
    assert listinfo(root) == listinfo(origin + "/mailman/listinfo/web-news") == "web-news"
    for extra in ["?next=2", "#a", "../", "subscribe", "/"]:
        assert not listinfo(root + extra)
    assert not listinfo(root.replace("https:", "http:"))
    assert not listinfo(root.rstrip("/") + ".")
    links = "".join(anchor(h, "Web-news Archives") for h in (
        "http://lists.example.org" + path, "https://another.example.org" + path, "//lists.example.org" + path,
        "/mailman/private/web-news/", "/pipermail/web/", "../pipermail/web-news/", path + "?tracking", path + "#"))
    links += anchor(path, "Subscribe") + "<footer>" + anchor(path, "Web-news Archives") + "</footer>"
    title = "Web-news Info Page"
    assert learned(root, root, archive(title, links)) == ([], [])
    for target in (origin + path, path):
        page = archive(title, links + anchor(target, "Web-news Archives"))
        assert learned(root, root, page) == ([], [origin + path])
        with pytest.raises(ValueError, match="wrong list introduction"):
            learned(root, root, page.replace(b"Web-news Info Page", b"Web Info Page"))
        with pytest.raises(ValueError, match="ambiguous"):
            learned(root, root, b"<base href='/'>" + page)
    calendar = archive("The web-news Archives", anchor("1999/date.html", "[ Date ]"))
    for other in ("https://another.example.org" + path, origin + "/pipermail/web/"):
        with pytest.raises(ValueError, match="wrong public calendar"):
            learned(root, other, calendar, parent=root)


def test_pianotech_index_and_topic_dates():
    from creeperman.d140 import resource_archives as r
    home = r.ROOTS["piano"]
    body = (b'<title>The pianotech Archives</title><a href="2001-December/date.html">[ Date ]</a>'
            b'<a href="2002-March/date.html">[ Date ]</a>')
    (page,), items = r.parse("piano", home, body)
    assert not items and page == "https://www.moypiano.com/ptg/pianotech.php/2001-December/date.html"
    page_body = (b"<title>The pianotech 2001-December Archive by Date</title>"
                 b'<a href="097964.html">new web site</a><a href="097966.html">strings</a>')
    _, (link,) = r.parse("piano", page, page_body)
    assert link["year"] == 2001 and link["url"].endswith("/2001-December/097964.html")
    with pytest.raises(ValueError):
        r.parse("piano", page, page_body.replace(b"2001", b"2000"))
