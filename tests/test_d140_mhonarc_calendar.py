"""Literal calendar, message and printed-date checks on a public list archive."""
import hashlib
from urllib.parse import urljoin

import pytest

from creeperman.d140.resource_archives import calendar, learned

ROOT = "https://public.example.org/lists/web-list/archives/"
LIST = "web-list /at/ lists.example.org"
PATH = "/lists/lists.example.org/web-list/archives/199812/maillist.html"
MONTH = urljoin(ROOT, PATH)
STAMP = "Thu, 31 Dec 1998 13:29:23 -0500"


def period(path=PATH, date="December, 1998:", label="[Date]"):
    return (f'<TR><TD><B>{date}\n</B></TD><TD><A HREF="{path}">{label}\n</A></TD>'
            '<TD><A HREF="threads.html">[Thread]</A></TD><TD></TR>')


def root(rows):
    title = LIST + " Mailing List Interface"
    return (f"<TITLE>{title}</TITLE><H1>{title}</H1>"
            '<FORM><SELECT><OPTION VALUE="199801">January, 1998</SELECT></FORM>'
            f"<TABLE>{rows}</TABLE>").encode()


def message(n, subject="Online database", stamp=STAMP):
    return (f'<li>\n<strong><a name="{n:05d}" href="msg{n:05d}.html">{subject}</a></strong>, '
            f'<em>Author</em> - {stamp}<br>')


def month(rows):
    return f'<title>{LIST}\n : Date Index</title>\n<ul>{rows}</ul>'.encode()


def test_lists_date_cell_requires_the_same_list_domain_printed_period_and_visible_sort():
    assert calendar(ROOT) == "web-list"
    rows = "".join(period(path) for path in (
        PATH.replace("lists.example", "other.example"), PATH.replace("web-list", "other-list"),
        PATH.replace("199812", "199811"), PATH.replace("199812", "199813"),
        PATH.replace("199812", "200212"), PATH.replace("/lists/", "/lists/../lists/"),
        PATH.replace("maillist", "threads"), "https://another.example.org"+PATH,
        "//public.example.org"+PATH, PATH+"?", PATH+"#sort", PATH.replace("1998", "199&#56;")
    ))
    rows += (period(date="November, 1998:") + period(label="[Thread]") +
             period().replace("<TR>", "<TR hidden>") + period().replace("HREF=", "ping='/' HREF=") +
             period().replace("HREF=", "onmouseover='go()' HREF="))
    assert learned(ROOT, ROOT, root(rows)) == ([], [])
    assert learned(ROOT, ROOT, root(rows + period() + period())) == ([], [MONTH])


@pytest.mark.parametrize("bad", [
    ROOT + "?", ROOT + "#", ROOT + "?page=1", ROOT + "../", ROOT.replace("https:", "http:"),
    ROOT.replace("web-list", "web-list."), ROOT.replace("web-list", "a/b"),
    ROOT.replace("public.", "user@public."), ROOT.replace(".org", ".org:444"),
])
def test_noncanonical_or_unbound_roots_are_not_public_calendars(bad):
    assert not calendar(bad)


def test_list_identity_does_not_follow_another_publisher_or_an_ambiguous_base():
    body = root(period())
    for bad in (body.replace(b"web-list", b"other", 1), body.replace(b"<H1>", b"<H1>wrong"),
                b'<base href="https://other.example.org/">' + body, b'<meta http-equiv="refresh">' + body):
        with pytest.raises(ValueError):
            learned(ROOT, ROOT, bad)


def test_original_subject_inherits_only_the_index_period_and_is_bound_to_real_position():
    first = message(7)
    body = month(first + message(8, "Announcement: new release", "31 Dec 98 18:29:23 GMT")
                 + message(9, "Re: Online database") + message(10, "Ordinary advice")
                 + message(11, "ANN: unsubscribe") + first)
    (lead, announcement), children = learned(ROOT, MONTH, body, parent=ROOT)
    assert not children
    assert lead == dict(url=urljoin(MONTH, "msg00007.html"), index=MONTH,
                        index_sha256=hashlib.sha256(body).hexdigest(), position=[4, 8], title="Online database",
                        href="msg00007.html", year=1998, rank=2)
    assert announcement["href"] == "msg00008.html" and announcement["rank"] == 1


def test_sorted_month_cannot_cross_a_publication_or_become_an_independent_root():
    body = month(message(1))
    for bad in (MONTH.replace("public.", "other."), MONTH.replace("lists.example", "other.example"),
                MONTH.replace("web-list", "other"), MONTH.replace("199812", "199512"),
                MONTH.replace("maillist", "threads"), MONTH+"?", MONTH+"#"):
        with pytest.raises(ValueError):
            learned(ROOT, bad, body, parent=ROOT)
    for parent in (None, MONTH, ROOT+"../"):
        with pytest.raises(ValueError):
            learned(ROOT, MONTH, body, parent=parent)
    with pytest.raises(ValueError):
        learned(ROOT, MONTH, body.replace(b"Date Index", b"Thread Index"), parent=ROOT)


@pytest.mark.parametrize("stamp", [
    "", "Wed, 31 Dec 1998 13:29:23 -0500", "Thu, 32 Dec 1998 13:29:23 -0500",
    "Mon, 30 Nov 1998 22:09:38 -0800", "31 Dec 1999 13:29:23 GMT", "31 Dec 99 13:29:23 GMT",
    "31 Dec 1998 24:00:00 GMT", "31 Dec 1998 13:29:23 -0500 / 01 Jan 1999 08:09:10 GMT",
])
def test_message_cannot_borrow_an_adjacent_timestamp_or_one_in_a_name_or_subject(stamp):
    bad = message(1, "Web sites - "+STAMP, stamp).replace("Author", STAMP)
    (item,), _ = learned(ROOT, MONTH, month(bad + message(2, stamp=STAMP+" (EST)")), parent=ROOT)
    assert item["href"] == "msg00002.html"


def test_messages_require_the_exact_numbered_local_link_and_same_visible_row():
    row = message(7)
    bad = "".join(row.replace("msg00007.html", target) for target in (
        "https://other.example.org/msg00007.html", "../msg00007.html",
        "msg00007.html#track", "msg00008.html", "msg0000&#55;.html",
    ))
    bad += (row.replace("<li>", "<li hidden>") + row.replace("href=", "download href=")
            + row.replace("href=", "onclick='go()' href=") + row.replace("href=", "ping='/' href=")
            + row.replace("<em>", '<a href="msg00001.html">Web links</a><em>'))
    assert learned(ROOT, MONTH, month(bad), parent=ROOT) == ([], [])


def test_witnessed_calendar_changes_path_on_the_same_provider_and_keeps_reference_semantics(tmp_path):
    pytest.importorskip("zstandard")
    from concurrent.futures import ThreadPoolExecutor

    from creeperman.d140 import directory_feed as feed, source_tree
    from creeperman.d140.common import database, decode
    from d140_support import responses
    from test_d140_directory_feed import RULES, setup
    from test_d140_directory_growth_feed import config, key, profile

    hub, worker, _ = setup(tmp_path)
    path = tmp_path/"profile.json"
    home = ROOT.replace("public.example.org", "www.educationworld.com")
    listing = urljoin(home, PATH)
    profile(path, home)
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=config(path), acquire=True,
                      opener=responses(RULES, (200, {}, root(period())), RULES, (200, {}, month(message(7)))))
    with ThreadPoolExecutor(1) as pool:
        owner.once(pool)
    assert set(owner.indexes) == {key(home), key(listing)}
    assert owner.witnesses[key(listing)]["parent"] == home
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 2
        task, = db.execute("SELECT description FROM tasks")
        item = decode(task[0])
        assert item["source_url"] == urljoin(listing, "msg00007.html")
        assert item["provider"] == "education" and item["origin_family"] == "listarchive"
        leaf = source_tree.classify(item)
        assert leaf.role == "reference" and leaf.year is None
    worker.opener = responses(RULES, (200, {}, b"<html>Guide</html>"))
    assert worker.tick()["state"] == "complete"
    worker.close()
