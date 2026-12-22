"""Local publication, auth-bound search scope, receipt and replay tests."""
from copy import deepcopy

import pytest

from creeperman.d140 import publisher_discovery as dc
from creeperman.d140 import publisher_partitions as pp


FORM = b"""<form action="/search" method="get">
<input name="search_text"><input name="search_lang_scope" value="dropdown">
<select name="selected_language"><option value="zh">Chinese</option>
<option value="es">Spanish</option><option value="ja">Japanese</option></select></form>"""
CATEGORIES = """<title>Searchable categories - pastinter.net directory</title>
<ul>
<li>2001年名录
<ul>
<li>行业--橡塑--中国</li>
<li>工商|餐饮、餐馆</li>
<li>行业--橡塑--外国</li>
</ul></li>
<li>Guía
<ul>
<li>Noticias|Agencias de prensa</li>
<li>Revistas</li>
<li>revistas</li>
</ul></li>
<li>2000年版
<ul>
<li>企業|新聞・ニュース</li>
</ul></li>
<li>不明名录
<ul>
<li>错误绑定</li>
</ul></li>
</ul>""".encode()
FIRST = dc.query("餐馆", "zh")


def library():
    return ("<title>Books - pastinter.net directory</title><table>" + "".join(
        f"<tr><td><b>{book}</b><span>ISBN: 1234567890123</span>"
        f"<span>Publication date: {publication}</span><span>Language: {language}</span></td></tr>"
        for book, publication, language in (("2001年名录", "200012", "zh-cn"),
                                            ("Guía", "199905", "es"), ("2000年版", "199911", "ja"),
                                            ("不明名录", "200202", "zh-cn"))) + "</table>").encode()


def data():
    return {dc.HOME: FORM, pp.CATALOG: library(), pp.CATEGORIES: CATEGORIES,
            FIRST: page("餐馆")}


def page(word):
    return (f"<title>Search Results for {word} - pastinter.net directory</title>"
            '<a href="/url/00112233445566778899abcd">View URL details</a>'
            "<span>Page 1 of 1 (1 result)</span>").encode()


def sources():
    raw = data()

    def load(site, url):
        return raw.get(url)

    source, terms = pp.headings(load)
    return raw, load, pp.proposal(source, terms, {})


def old(load):
    return dc.discover(dc.partitions({"zh": ["餐馆"]}, ()), load)


def test_exact_edition_over_isbn_title_year_and_actual_form():
    raw, load, proposed = sources()
    checked = pp.verify(proposed, load, expected=proposed["digest"])
    assert checked == proposed
    editions = checked["source"]["editions"]
    assert editions["2001年名录"]["publication"] == "200012"
    assert editions["2000年版"]["publication"] == "199911"
    assert "不明名录" not in editions
    rows = {q["term"]: q for q in checked["queries"]}
    assert set(rows) == {"橡塑", "餐饮", "餐馆", "Agencias", "prensa", "Revistas", "新聞", "ニュース"}
    assert len(rows["橡塑"]["refs"]) == len(rows["Revistas"]["refs"]) == 2
    assert rows["橡塑"]["refs"][0]["line"] == 5
    raw[dc.HOME] = FORM.replace(b'value="es"', b'value="de"')
    assert all(k[0] != "es" for k in pp.headings(load)[1])


@pytest.mark.parametrize("key", [dc.HOME, pp.CATALOG, pp.CATEGORIES])
def test_require_the_original_form_book_and_category_bytes(key):
    raw, load, proposed = sources()
    raw[key] += b" "
    with pytest.raises(ValueError):
        pp.verify(proposed, load, expected=proposed["digest"])
    raw.pop(key)
    with pytest.raises(ValueError):
        pp.headings(load)


def test_unsupported_chapter_and_changed_ranking_cannot_be_injected():
    _, load, proposed = sources()
    corrupt = deepcopy(proposed)
    corrupt["queries"][0]["signal"] = dict(ids=3, keys=3, paid=3, units=2)
    corrupt["digest"] = dc._hash(corrupt)
    with pytest.raises(ValueError, match="ranking"):
        pp.verify(corrupt, load, expected=proposed["digest"])
    corrupt = deepcopy(proposed)
    corrupt["queries"][0]["url"] = dc.query("unknown", "en")
    corrupt["digest"] = dc._hash(corrupt)
    with pytest.raises(ValueError, match="edition or query"):
        pp.verify(corrupt, load, expected=corrupt["digest"])


def test_edition_term_score_deduplicates_both_id_and_host_year():
    _, load, _ = sources()
    observed = [
        dict(id="11", labels=["餐饮"], year=2000, host="a.example"),
        dict(id="11", labels=["餐饮"], year=2000, host="a.example"),
        dict(id="11", labels=["餐饮"], year=2001, host="a.example"),
        dict(id="22", labels=["餐饮"], year=2001, host="a.example"),
        dict(id="33", labels=["橡塑"], year=2000, host="b.example")]
    paid = {(2000, "a.example"): 2605, (2001, "a.example"): 6789}
    scores = pp.evidence_scores(observed, paid, ["餐饮", "橡塑"])
    assert scores["餐饮"] == dict(ids=2, keys=2, paid=2, units=9394)
    assert scores["橡塑"] == dict(ids=1, keys=1, paid=0, units=0)
    source, terms = pp.headings(load)
    proposal = pp.proposal(source, terms, {("zh", word): value for word, value in scores.items()})
    assert [q["term"] for q in pp.candidates(old(load), proposal, supported_only=True)] == ["餐饮", "橡塑"]
    with pytest.raises(ValueError):
        pp.evidence_scores(observed, {(2000, "a.example"): -1}, ["餐饮"])


def test_appending_keeps_seen_digests_and_matches_full_rediscovery(tmp_path):
    raw, load, proposed = sources()
    before = old(load)
    snapshot = deepcopy(before)
    additions = pp.candidates(before, proposed, languages=("zh", "es", "ja"))
    assert all(item["url"] != FIRST for item in additions)
    expanded = pp.extend(before, load, additions + additions)
    assert before == snapshot
    assert before["pages"] == expanded["pages"] and before["seen_digest"] == expanded["seen_digest"]
    assert len(expanded["pending"]) == len(additions)
    assert all(p["parent"]["url"] == dc.HOME and p["number"] == 1 for p in expanded["pending"])
    assert pp.extend(expanded, load, additions) == expanded
    target = next(q for q in additions if q["term"] == "橡塑")
    raw[target["url"]] = page(target["term"])
    path = tmp_path / "local.json"
    pin = dc.checkpoint(path, expanded)
    renewed = dc.discover(expanded["plan"], load, previous=dc.restore(path, expected=pin))
    assert renewed == dc.discover(expanded["plan"], load)
    assert all(p["url"] not in (FIRST, target["url"]) for p in renewed["pending"])
    assert not renewed["problems"]
    assert len(renewed["pending"]) == len(additions) - 1


def test_append_checks_language_scope_and_original_parent():
    raw, load, proposed = sources()
    before = old(load)
    with pytest.raises(ValueError, match="language"):
        pp.extend(before, load, dc.partitions({"ko": ["text"]}, ())["searches"])
    with pytest.raises(ValueError, match="canonical"):
        pp.extend(before, load, [dict(proposed["queries"][0], url=dc.HOME)])
    raw[dc.HOME] += b" "
    with pytest.raises(ValueError, match="form"):
        pp.extend(before, load, proposed["queries"])
