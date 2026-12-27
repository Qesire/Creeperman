"""Only matching dispatch and homepage evidence may enter manual review."""
import hashlib

import pytest

from creeperman.d140.linuxfr_screen import screen
from test_d140_linuxfr_archive import PAGE, ROOT, entry, listing


INDEX = PAGE + "1905"
ARTICLE = ROOT + "la-nouvelle"
HOST = "www.plume.org"
HREF = "http://" + HOST
TITLE = "Le site de Plume change de style"
PREFIX = "La page de garde de "
LINK = f'<a href="{HREF}">{HOST}</a>'
NOTE = "<p>NdM. : cette dépêche a été initialement publiée le 21/05/1999 à 00h14.</p>"
BODY = f"<p>{PREFIX}{LINK} est jolie et bien faite.</p>{NOTE}"
ITEM = entry(title=TITLE, content="\n" + BODY)
POS = [93, len("<p>" + PREFIX)]
ROW = dict(kind="html_reference", source_original_url=ARTICLE, origin_family="datedarchive",
           original_url=HREF, raw_reference=HREF, hostname=HOST, anchor_text=HOST,
           attribute="href", tag="a", locator="document", reference_role="navigation",
           observed_year=None, year_evidence_for_target=False, rewrite=None, position=POS,
           context_before="Dépêches\n\n" + PREFIX)


def test_only_a_review_signal_no_target_year():
    body = listing(ITEM)
    row, = screen(INDEX, body, ARTICLE, iter([dict(ROW, kind="text_url"), ROW]))
    assert row["review_only"] is True and not {"year", "witness", "selector", "credit"} & row.keys()
    assert row["hostname"] == HOST and row["href"] == HREF and row["anchor_text"] == HOST
    assert row["title"] == TITLE and row["published"] == "1999-05-21" and row["reason"]
    assert row["position"] == POS and row["index_position"] == [4, POS[1]]
    assert row["article_url"] == ARTICLE and row["index_url"] == INDEX
    assert row["index_sha256"] == hashlib.sha256(body).hexdigest()


def test_named_target_in_title_and_matching_printed_address():
    text = "Le site est très intéressant, notamment sa documentation.\n"
    prefix = "Allez donc voir "
    body = listing(entry(title=HREF + " est ouvert", content=text + prefix + LINK.replace(
        ">" + HOST + "<", ">" + HREF + "/<")))
    obs = dict(ROW, anchor_text=HREF + "/", context_before=text + prefix, position=[77, len(prefix)])
    hit, = screen(INDEX, body, ARTICLE, [obs])
    assert hit["hostname"] == HOST and hit["anchor_text"] == HREF + "/"


@pytest.mark.parametrize("item", [
    ITEM + ITEM, ITEM.replace(TITLE, "Un excellent site"), ITEM.replace("Plume", "Plumette"),
    ITEM.replace("est jolie et bien faite", "est en ligne"), ITEM.replace("jolie", "site du mois"),
    ITEM.replace(TITLE, TITLE + " reçoit le prix"), ITEM.replace("21/05/1999", "20/05/1999"),
    ITEM.replace(LINK, LINK + LINK), ITEM.replace(LINK, "<footer>" + LINK + "</footer>"),
    ITEM.replace(LINK, "<aside>" + LINK + "</aside>"), ITEM.replace(LINK, ""),
    ITEM.replace(LINK, LINK.replace(HREF, "Voir ici")), ITEM.replace(HREF, HREF + "/article"),
    ITEM.replace(LINK, LINK.replace('href=', 'onclick="go()" href=')),
    ITEM.replace(PREFIX, "Un logiciel excellent figure sur le site de "),
    ITEM.replace("21/05/1999", "21/05/19990"),
    ITEM.replace("entry-content", "author"), ITEM.replace("articleBody", "relatedLinks"),
    ITEM.replace('href="https://auteur.fr/"', f'href="{HREF}"').replace(LINK, "Plume"),
    ITEM.replace("21 mai 1999", "22 mai 1999"), ITEM.replace("</article>", ""),
])
def test_excludes_byline_footer_secondhand_awards_and_unbound_material(item):
    assert screen(INDEX, listing(item), ARTICLE, [ROW]) == []


@pytest.mark.parametrize("change", [
    dict(source_original_url=ARTICLE+"-2"), dict(origin_family="other"),
    dict(context_before="Aller plus loin\n"), dict(position=[100, 0]), dict(position=[True, POS[1]]),
    dict(hostname=HOST.removeprefix("www.")), dict(raw_reference="click"), dict(original_url=HREF + "/"),
    dict(anchor_text="Autre"), dict(kind="text_url"), dict(rewrite="archive"),
    dict(tag="link"), dict(reference_role="embedded"), dict(attribute="src"),
    dict(year_evidence_for_target=True), dict(observed_year=1999), dict(extraction={"status": "rejected"}),
])
def test_exact_undated_observation_required(change):
    assert not screen(INDEX, listing(ITEM), ARTICLE, [dict(ROW, **change)])


def test_rejects_ambiguous_evidence_and_wrong_index():
    body = listing(ITEM)
    assert not screen(INDEX, body, ARTICLE, [])
    assert not screen(INDEX, body, ARTICLE, [ROW, ROW])
    assert not screen(PAGE + "1904", body, ARTICLE, [ROW])
    assert not screen(INDEX.replace("linuxfr.org", "example.org"), body, ARTICLE, [ROW])
    assert not screen(INDEX, body, ARTICLE + "-2", [ROW])
