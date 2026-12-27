"""Only dated dispatches are downloadable. Their cited websites remain undated."""
import hashlib

import pytest

from creeperman.d140.linuxfr_archive import ROOT, parse, parse_with_neighbors

PAGE = "https://linuxfr.org/news?page="
TITLE = "<title>Les dépêches - LinuxFr.org</title>\n"
LAST = '<span class="last"><a href="/news?page=1905">Dernier&nbsp;›</a></span>'
PREVIOUS = '<span class="prev"><a rel="prev" href="/news?page=1904">‹ Précédent</a></span>'


def pager(number, anchors):
    return ('<nav class="toolbox"><nav class="pagination" role="navigation">'
            f'<span class="page current">{number}</span>{anchors}</nav></nav>')


def entry(slug="la-nouvelle", title="Nouvelle", year=1999, content=""):
    return ('<article class="node hentry news"><header><h1 class="entry-title">\n'
            f'<a href="/news/{slug}">{title}</a></h1>'
            '<span class="posted_by_spanblock"><a href="https://auteur.fr/">Site personnel</a>'
            f'<time class="updated" datetime="{year}-05-21T00:14:31+02:00">le 21 mai {year} à 00:14</time>'
            '</span></header>'
            f'<div class="content entry-content" itemprop="articleBody">{content}</div></article>')


def listing(articles, anchors=PREVIOUS):
    return (TITLE + pager(1905, anchors) + '<main id="contents">' + articles + '</main>').encode()


def test_witnessed_dynamic_last_page_and_repeated_controls():
    for number, link in (("1905", LAST), ("20123", '<a rel="last" href="/news?page=20123">Fin</a>')):
        nav = pager(1, link)
        body = (TITLE + nav + entry() + nav).encode()
        assert parse(ROOT, body) == ([], PAGE + number)
        assert parse_with_neighbors(ROOT, body) == ([], [PAGE + number])


@pytest.mark.parametrize("links", [
    LAST.replace("Dernier", "Suivant"), LAST.replace('class="last"', 'class="next"'),
    LAST.replace("href=", 'rel="next" href='), LAST.replace("href=", 'ping="/ping" href='),
    LAST.replace("/news?", "//linuxfr.org/news?"), LAST.replace("1905", "01905"),
    LAST.replace("1905", "0"), LAST.replace("1905", "1"), LAST.replace("1905", "1905#view"),
    LAST.replace("1905", "1905&sort=hot"), LAST + LAST.replace("1905", "1906"),
])
def test_no_invented_last_page(links):
    assert parse(ROOT, (TITLE + pager(1, links)).encode()) == ([], None)


def test_no_pagination_from_a_dispatch():
    assert parse(ROOT, (TITLE + entry(content=pager(1, LAST))).encode()) == ([], None)


def test_receipt_binds_the_dispatch_not_its_references():
    body = listing(entry(content='<a href="https://exemple.fr/">Exemple</a>'), PREVIOUS * 2)
    rows, more = parse(PAGE + "1905", body)
    assert more == PAGE + "1904"
    assert rows == [dict(index=PAGE + "1905", href="/news/la-nouvelle", url=ROOT + "la-nouvelle",
                         title="Nouvelle", position=[3, 0], published="1999-05-21", year=1999,
                         rank=2, index_sha256=hashlib.sha256(body).hexdigest())]


@pytest.mark.parametrize("marker", ["Un site", "Annuaire", "Présentation", "Dossier", "Critique",
                                     "Sélection de ressources", "Fnac.net", "www.exemple.fr"])
def test_features_then_external_body_links_then_plain_dispatches(marker):
    rows, _ = parse(PAGE + "1905", listing(
        entry("normal") + entry("interne", content='<a href="//www.linuxfr.org/abc">Voir</a>') +
        entry("externe", content='<a href="//exemple.fr">Voir</a>') + entry("dossier", marker)))
    assert [(item["href"], item["rank"]) for item in rows] == [
        ("/news/dossier", 3), ("/news/externe", 2), ("/news/normal", 1), ("/news/interne", 1)]


@pytest.mark.parametrize("bad", [
    entry().replace("21 mai", "22 mai"), entry().replace("à 00:14", "à 14:00"),
    entry().replace("-05-21", "-02-31"), entry().replace("+02:00", "+02:99"),
    entry().replace("posted_by", "edited_by"),
    entry().replace('class="updated"', "hidden"), entry().replace("</time>", ""),
    entry().replace("entry-title", "subtitle"), entry().replace("href=", "onclick='go()' href=", 1),
    entry("slug#redirect"), entry("slug.md"), entry("../sortie"), entry("slug?x=1"),
    entry().replace("/news/", "//exemple.fr/news/"), entry().replace("</article>", ""),
])
def test_only_actual_titles_with_matching_printed_and_machine_dates(bad):
    assert parse(PAGE + "1905", listing(bad)) == ([], None)


def test_only_one_hop_and_stop_at_2002():
    for bad in (PREVIOUS.replace("1904", "1903"), PREVIOUS.replace('rel="prev"', 'rel="next"'),
                PREVIOUS + PREVIOUS.replace("1904", "1905"), ""):
        assert parse(PAGE + "1905", listing(entry(), bad))[1] is None
    rows, more = parse(PAGE + "1905", listing(entry("a", year=2002) + entry("b", year=2001)))
    assert [row["year"] for row in rows] == [2001]
    assert more is None


def numbered(n):
    return f'<span class="page"><a href="/news?page={n}">{n}</a></span>'


def test_advance_from_prev_in_page_order_without_duplicating_visible_controls():
    links = PREVIOUS + numbered(1902) + numbered(1903) + PREVIOUS.replace("‹ Précédent", "1904")
    body = listing(entry(year=2000), links) + pager(1905, links).encode()
    rows, more = parse_with_neighbors(PAGE + "1905", body)
    assert more == [PAGE + "1904", PAGE + "1903", PAGE + "1902"]
    assert parse(PAGE + "1905", body) == (rows, more[0])


@pytest.mark.parametrize("bad", [
    "", numbered(1903).replace(">1903<", ">1902<"), numbered(1903).replace("=1903", "=1902"),
    numbered(1903).replace('href="', 'href="//linuxfr.org'), numbered(1903).replace("1903", "01903"),
    numbered(1903).replace('href=', 'hidden href='), numbered(1903).replace('href=', 'ping="/p" href='),
    numbered(1903).replace('href=', 'rel="next" href='), numbered(1903).replace(">1903<", ">１９０３<"),
])
def test_neighbors_stop_at_first_missing_or_mislabelled_link(bad):
    body = listing(entry(), PREVIOUS + bad + numbered(1902))
    assert parse_with_neighbors(PAGE + "1905", body)[1] == [PAGE + "1904"]


def test_no_neighbors_without_a_valid_prev_in_same_pager():
    links = numbered(1903) + numbered(1902)
    for bad in ("", numbered(1904), PREVIOUS.replace("1904", "1903"), PREVIOUS + PREVIOUS.replace("1904", "1902")):
        assert parse_with_neighbors(PAGE + "1905", listing(entry(), bad + links))[1] == []
    body = listing(entry(), PREVIOUS) + pager(1905, links).encode()
    assert parse_with_neighbors(PAGE + "1905", body)[1] == [PAGE + "1904"]
    body = listing(entry(), PREVIOUS + numbered(1903)) + pager(1905, PREVIOUS + numbered(1902)).encode()
    assert parse_with_neighbors(PAGE + "1905", body)[1] == [PAGE + "1904", PAGE + "1903"]


def test_year_boundary_narrows_the_window_before_stopping():
    links = PREVIOUS + numbered(1903)
    for articles, expected in [
        ("", []), (entry().replace("mai", "juin"), []),
        (entry(year=2000) + entry("b", year=2001), [PAGE + "1904"]),
        (entry(year=2001) + entry("b", year=2002), []),
    ]:
        assert parse_with_neighbors(PAGE + "1905", listing(articles, links))[1] == expected


def test_deduplicate_only_agreeing_publication_days():
    rows, _ = parse(PAGE + "1905", listing(entry() * 2 + entry("other") + entry("other", year=2000)))
    assert [row["url"] for row in rows] == [ROOT + "la-nouvelle"]


@pytest.mark.parametrize("url", [ROOT.replace("https:", "http:"), ROOT.replace("//", "//www."),
                                 ROOT + "?page=2", PAGE + "01", PAGE + "1", PAGE + "2&sort=id"])
def test_exact_archive_url(url):
    with pytest.raises(ValueError, match="archive URL"):
        parse(url, listing(entry()))


def test_exact_publisher_and_no_base_rewriting():
    for body in (listing(entry()).replace(TITLE.encode(), b""), b'<base href="https://exemple.fr">' + listing(entry())):
        with pytest.raises(ValueError, match="wrong LinuxFr archive"):
            parse(PAGE + "1905", body)


def test_terminal_year_follows_observed_neighbors_until_runway_tapers():
    # The archive runs newest-first within each page. Only consecutive,
    # witnessed numbered links are eligible even with a year of runway.
    links = PREVIOUS + numbered(1903) + numbered(1902) + numbered(1900)

    def page(day, slug):
        return (entry(slug, year=2001).replace("05-21", f"12-{day:02d}")
                .replace("21 mai", f"{day:02d} décembre"))

    def next_pages(a, b):
        return parse_with_neighbors(PAGE+"1905", listing(page(a, "a")+page(b, "b"), links))[1]
    assert next_pages(24, 23) == [PAGE+"1904", PAGE+"1903", PAGE+"1902"]
    assert next_pages(27, 26) == [PAGE+"1904", PAGE+"1903"]
    assert next_pages(31, 30) == [PAGE+"1904"]
    assert next_pages(20, 21) == [PAGE+"1904"]
    missing = listing(page(18, "a")+page(17, "b")+page(15, "c").replace("décembre", "juin"), links)
    assert parse_with_neighbors(PAGE+"1905", missing)[1] == [PAGE+"1904"]
