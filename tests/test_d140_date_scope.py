"""Offline cross-audit for date ownership, original selectors and old receipt replay."""
import pytest
from creeperman.d140 import directory_found as found, directory_pattern as pattern
from creeperman.d140.proposal_overlap import _entry

URL="https://publisher.edu/links.html"
HEAD="<title>Botany Links</title><h1>Botany Web Directory</h1>"
DATE="Last updated: 27 August 1999"


def items(n=8,*,scheme="http",label="Garden",path="/"):
    return "<ul>"+"".join(
        f'<li><a href="{scheme}://garden{i}.org{path}">{label} {i}</a></li>'
        for i in range(n))+"</ul>"


@pytest.fixture
def verify(monkeypatch):
    parser=found.Rules()
    monkeypatch.setattr(found.review,"PARSERS",dict(found.review.PARSERS))
    monkeypatch.setattr(found.review,"ROUTES",dict(found.review.ROUTES))
    monkeypatch.setattr(found.editions,"AUTHORITY",dict(found.editions.AUTHORITY))
    found.authorize(parser)
    def run(body):
        raw=body.encode()
        rule,entries=pattern.derive(URL,raw)
        if not entries:
            assert rule is None
            return []
        assert rule["structure_version"]==3 and rule["validation"]=="single_document_native_replay"
        assert len(entries)==rule["train"]+rule["holdout"]
        for e in entries:
            _entry(e)
        assert pattern.matches(URL,raw,rule)==entries
        assert found.pretest(URL,raw,rule,parser)==entries
        return entries
    return run


@pytest.mark.parametrize("other",[
    "<h2>Lab news</h2><p>Lab opening hours "+DATE+"</p><h2>Research sites</h2>",
    "<h2>Lab news</h2><p>"+DATE+"</p><h2>Research sites</h2>",
    "<p>Lab opening hours "+DATE+"</p>",
    "<p hidden>"+DATE+"</p>",
    "<footer>Other publication "+DATE+"</footer>",
    "<p>Last updated: 29 February 1999</p>",
    "<p>Copyright 1999</p>",
])
def test_no_date_from_unrelated_content(verify,other):
    assert verify(HEAD+other+items())==[]


def test_entry_date_remains_in_one_list_item(verify):
    body=HEAD+items().replace("Garden 0</a>","Garden 0</a> (this garden only, "+DATE+")")
    rows=verify(body)
    assert [(r["year"],r["selector"]["hostname"]) for r in rows]==[(1999,"garden0.org")]
    assert "entry at li " in rows[0]["witness"]["date_basis"]
    assert verify(HEAD+items().replace("Garden 0","Garden "+DATE))==[]
    assert verify(HEAD+items().replace("Garden 0</a>","Garden 0</a> (opening hours "+DATE+")"))==[]


def test_section_ranges_can_have_different_years(verify):
    result=verify(HEAD+"<h2>Garden links</h2><p>"+DATE+"</p>"+items(2)+
                  "<h2>Lab notes</h2>"+items(3)+
                  "<h2>Research sites</h2><p>Last updated March 20, 1998</p>"+items(1))
    assert [(r["year"],r["selector"]["hostname"]) for r in result]==[
        (1999,"garden0.org"),(1999,"garden1.org"),(1998,"garden0.org")]
    assert all("section at p " in r["witness"]["date_basis"] for r in result)


@pytest.mark.parametrize("opts",[
    {"scheme":"https"},{"path":"/page2.html"},{"path":"/map/?a=1"},{"path":"/#map"},
    {"label":"植物园"},{"path":"/~user/projects/1998/profile.htm"},
])
def test_keep_exact_navigational_address(verify,opts):
    body=HEAD+items(**opts)+"<p>"+DATE+"</p>"
    rows=verify(body)
    assert len(rows)==8
    assert all(r["selector"]["reference"] in body for r in rows)


@pytest.mark.parametrize("path",["/file.pdf","/out?url=other","/redir.php","/2022/page.html"])
def test_non_site_and_rewrite_addresses(verify,path):
    assert not verify(HEAD+items(path=path)+"<p>"+DATE+"</p>")


def test_local_advertising_and_repeated_dates(verify):
    body=HEAD+items()+"<p>"+(DATE+". ")*4+"</p><p>Sponsored links</p>"
    assert len(verify(body))==8
    flagged=body.replace("Garden 0</a>", "Garden 0</a> (advertisement)")
    rows=verify(flagged)
    assert len(rows)==7 and rows[0]["selector"]["hostname"]=="garden1.org"
    assert len(verify(HEAD+items(1)+"<p>"+DATE+"</p>"))==1


def test_no_daily_size_floor_or_ceiling(verify):
    header=("<title>New links in August 1999</title><h1>New links in August 1999</h1>"
            "<strong>August 27, 1999</strong>")
    assert len(verify(header+items(1)))==1
    assert len(verify(header+items(351)))==351


def test_only_edited_bookmark_has_migration_risk(verify):
    head="<!DOCTYPE NETSCAPE-Bookmark-file-1><title>Bookmarks for Research</title><dl>"
    base="".join(f'<dt><a href="http://garden{i}.org/" add_date="899388863">Garden {i}</a>' for i in range(4))
    late='<dt><a href="http://later.net/" add_date="1500000000">Later</a>'
    assert len(verify(head+base+late+"</dl>"))==4
    changed=base.replace("add_date=",'last_modified="1500000000" add_date=',1)
    assert len(verify(head+changed+late+"</dl>"))==3
    visited=base.replace("add_date=",'last_visit="1500000000" add_date=',1)
    assert len(verify(head+visited+late+"</dl>"))==4


def test_legacy_and_v2_exact_replay_is_separate_from_new_selection():
    raw=(HEAD+items()+"<p>"+DATE+"</p>").encode()
    for kwargs in [dict(legacy=True),dict(structure_version=2),{}]:
        rule,rows=pattern.derive(URL,raw,**kwargs)
        assert len(rows)==8 and pattern.matches(URL,raw,rule)==rows
        with pytest.raises(ValueError):
            pattern.matches(URL,raw.replace(b"Garden 1",b"New Garden"),rule)
    unrelated=(HEAD+"<p>Lab opening hours "+DATE+"</p>"+items()).encode()
    v2,old=pattern.derive(URL,unrelated,structure_version=2)
    assert len(pattern.matches(URL,unrelated,v2))==len(old)==8
    assert not pattern.derive(URL,unrelated)[1]
