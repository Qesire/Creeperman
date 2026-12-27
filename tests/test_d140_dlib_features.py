"""Magazine leads bind to their exact issue and do not date target sites."""
import hashlib

import pytest

from creeperman.d140 import dlib_features as features, dlib_directory, issue_catalogs, source_tree


HEADER = '<title>D-Lib Magazine (March 1999)</title>'
TYPE = 'The Mathematics Archives'
PROFILE = f'<a href="fife/03fife.html">{TYPE}</a>'
APRIL = '<title>D-Lib Magazine (April 1999)</title>'
FEATURE = '<a href="04image.html">featured collection</a>'
BASE = 'https://www.dlib.org/dlib/'


def test_exact_source_binding_and_column_label_before_named_references():
    key = "dlib9904"
    raw = (APRIL+'\nCaf\xe9 '+FEATURE+'\n'+FEATURE.replace("featured", "Featured")).encode("latin1")
    row, = features.candidates(key, raw)
    assert row == dict(origin_family="dlibfeature", key=key, index=issue_catalogs.PAGES[key],
                       index_sha256=hashlib.sha256(raw).hexdigest(), title="featured collection",
                       position=[2, 5], href="04image.html", url=BASE+"april99/04image.html",
                       rank=3, edition="1999-04", period="April 1999", years=[1999])
    assert features.issue(row["url"]) == "1999-04"
    assert not dlib_directory.entries(row["url"], raw)
    assert not features.candidates(key, APRIL.encode())


def test_monthly_resource_profiles_need_title_and_relative_path():
    named = '<a href="03ober.html">The California Digital Library</a>'
    first, second = features.candidates("dlib9903", (HEADER+PROFILE+named).encode())
    assert first["title"] == TYPE and first["rank"] == 2
    assert first["url"] == BASE+"march99/fife/03fife.html"
    assert features.issue(first["url"]) == "1999-03"
    assert second["url"] == BASE+"march99/03ober.html"
    for bad in (PROFILE.replace(TYPE, "Building Digital Libraries"),
                PROFILE.replace("03fife", "03ober"), PROFILE.replace("fife/03fife", "03ober"),
                PROFILE.replace("fife/03fife", "03bookreview"), PROFILE.replace("fife/03fife", "03letters"),
                PROFILE.replace(TYPE, TYPE+" - Reader Comment")):
        assert not features.candidates("dlib9903", (HEADER+bad).encode())


def test_combined_edition_retains_both_months_and_deduplicates_the_caption():
    header = ('<title>D-Lib Magazine (July 2001)</title>'
              '<img src="images/banner_jul-aug01.gif" alt="D-Lib Magazine">')
    link = '<a href="07featured-collection.html">Featured Collection</a>'
    named = link.replace("Featured Collection", "A named collection")
    row, = features.candidates("dlib0107", (header+link+named).encode())
    assert row["edition"] == "2001-07" and row["period"] == "July/August 2001"
    assert row["url"] == BASE+"july01/07featured-collection.html"
    assert not features.candidates("dlib0107", (header+named).encode())
    with pytest.raises(ValueError, match="wrong D-Lib issue"):
        features.candidates("dlib0107", (header+link).replace("jul-aug01", "jul01").encode())


def test_modern_column_and_directory_rank_ahead_of_unrelated_articles():
    header = '<title>D-Lib Magazine (September 2000)</title>'
    directory = '<a href="pearce/09pearce.html">Directories of Libraries and Related Organizations</a>'
    link = '<a href="09featured-collection.html">featured collection</a>'
    articles = ('<a href="09letters.html">Featured Collection</a>'
                '<a href="09bookreview.html">Directories of Libraries and Related Organizations</a>'
                '<a href="sweet/09sweet.html">Archives Described at Collection Level</a>'
                '<a href="09inbrief.html#site">A new Web Site</a>')
    rows = features.candidates("dlib0009", (header+directory+articles+link).encode())
    assert [(r["rank"], r["href"]) for r in rows] == [(3, "09featured-collection.html"), (2, "pearce/09pearce.html")]


def test_feed_keeps_the_pointers_identity_and_uses_a_separate_undated_reference_family():
    pytest.importorskip("zstandard")
    from creeperman.d140 import directory_feed

    clips = '<a href="04clips.html#pointers">Pointers in this Column</a>'
    page = (APRIL+clips+FEATURE).encode()
    old, lead = directory_feed.candidates("dlib9904", page)
    assert old["url"] == BASE+"april99/04clips.html" and "origin_family" not in old
    assert [lead] == features.candidates("dlib9904", page)
    assert lead["index"] == old["index"] and lead["index_sha256"] == old["index_sha256"]
    task = dict(source_url=lead["url"], contract="directory-dlibfeature-v1", origin_family=lead["origin_family"],
                provider="registered", format="html")
    leaf = source_tree.classify(task)
    assert leaf.series == "dlib-collections" and leaf.role == "reference" and leaf.year is None


@pytest.mark.parametrize("bad", [
    FEATURE.replace("04image", "03image"), FEATURE.replace("04image", "04clips"),
    FEATURE.replace("04image", "04featured-collection"), FEATURE.replace("04image", "../04image"),
    FEATURE.replace("04image", "//foreign.example.org/04image"), FEATURE.replace(".html", ".html#cover"),
    FEATURE.replace(".html", ".html?x"), FEATURE.replace("featured collection", "Image courtesy of the Library"),
    FEATURE.replace("<a ", "<a hidden "), FEATURE.replace("<a ", '<a href="foreign.html" '),
    FEATURE.removesuffix("</a>"), f"<a>{FEATURE}</a>", f"<script>{FEATURE}</script>",
    '<base href="https://wrong.example.org/">'+FEATURE,
])
def test_reject_generic_images_foreign_routes_and_ambiguous_anchors(bad):
    assert not features.candidates("dlib9904", (APRIL+bad).encode())


def test_year_month_and_issue_path_cannot_be_borrowed():
    for header in (HEADER, APRIL.replace("1999", "1998")):
        with pytest.raises(ValueError, match="wrong D-Lib issue"):
            features.candidates("dlib9904", (header+FEATURE).encode())
    assert not features.candidates("dlib9904", (APRIL+HEADER+FEATURE).encode())
    with pytest.raises(ValueError, match="monthly contents"):
        features.candidates("dlibyear99", (APRIL+FEATURE).encode())
    for path in ("april99/04image.html#cover", "april99/04image.html?query", "april99/04letters.html",
                 "april99/04clips.html", "april99/04contents.html", "august00/08featured-collection.html",
                 "march99/03image.html", "march99/fife/04fife.html", "april99/fife/03fife.html"):
        assert not features.issue(BASE+path)
