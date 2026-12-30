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
    def run(body,version=5):
        raw=body.encode()
        rule,entries=pattern.derive(URL,raw,structure_version=version)
        if not entries:
            assert rule is None
            return []
        assert rule["structure_version"]==version and rule["validation"]=="single_document_native_replay"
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
    for kwargs in [dict(legacy=True),dict(structure_version=2),dict(structure_version=3),
                   dict(structure_version=4),{}]:
        rule,rows=pattern.derive(URL,raw,**kwargs)
        assert len(rows)==8 and pattern.matches(URL,raw,rule)==rows
        with pytest.raises(ValueError):
            pattern.matches(URL,raw.replace(b"Garden 1",b"New Garden"),rule)
    unrelated=(HEAD+"<p>Lab opening hours "+DATE+"</p>"+items()).encode()
    v2,old=pattern.derive(URL,unrelated,structure_version=2)
    assert len(pattern.matches(URL,unrelated,v2))==len(old)==8
    assert not pattern.derive(URL,unrelated)[1]


@pytest.mark.parametrize("first,second",[
    ("<section><h2>Garden links</h2><p>"+DATE+"</p>","</section><section>"),
    ("<article><p>"+DATE+"</p>","</article><article>"),
    ("<h2>Garden links</h2><p>Links list "+DATE+"</p>","<h2>Lab news</h2>"),
])
def test_publisher_date_cannot_jump_a_region(verify,first,second):
    body=HEAD+first+items(1)+second+items(1).replace("garden0","other")
    assert [v["selector"]["hostname"] for v in verify(body)]==["garden0.org"]
    v3,rows=pattern.derive(URL,body.encode(),structure_version=3)
    assert len(rows)==2 and pattern.matches(URL,body.encode(),v3)==rows


@pytest.mark.parametrize("note",["Moved to a new address","expired domain","site moved here","已迁至新网址"])
def test_preserve_adjacent_unchanged_site(verify,note):
    body=HEAD+"<p>"+DATE+"</p>"+items(2).replace("Garden 0</a>","Garden 0</a> ("+note+")")
    assert [r["selector"]["hostname"] for r in verify(body)]==["garden1.org"]
    assert len(verify(HEAD+"<p>"+DATE+"</p>"+items(1,path="/advertising/media.html")))==1


@pytest.mark.parametrize("name,stamp",[
    ("植物学网站目录","最后更新：1999年8月27日"),
    ("植物リンク集","最終更新日：1999年8月27日"),
    ("植物學連結","最後更新：1999年"),
    ("Botany Links","Links checked: 1999"),
    ("Botany Links","Last updated 1999"),
])
def test_year_precision_and_language(verify,name,stamp):
    body=f"<title>{name}</title><h1>{name}</h1><p>{stamp}</p>"+items(2)
    rows=verify(body)
    assert len(rows)==2 and all(v["year"]==1999 for v in rows)
    assert stamp in rows[0]["witness"]["date_basis"]
    assert pattern.qualified_entries(URL,body.encode())==rows


@pytest.mark.parametrize("stamp",["Last updated 1999-2001","Links checked: 1999 or 1998",
                                  "最后更新：1999年2月29日","Last updated 3 April 1999–1998"])
def test_invalid_year_only_and_date_ranges(verify,stamp):
    assert not verify(HEAD+"<p>"+stamp+"</p>"+items(2))


def test_authority_requires_a_dated_publication(verify):
    generic="<title>Links</title><h1>Links</h1><p>"+DATE+"</p>"+items(1)
    assert verify(generic) and not pattern.qualified_entries(URL,generic.encode())
    signed='<meta name="publisher" content="Botany Society">'
    assert not pattern.qualified_entries(URL,(signed+items(1)).encode())
    body=(signed+generic).encode()
    rule,rows=pattern.derive(URL,body)
    assert pattern.qualified_entries(URL,body)==rows
    assert rows[0]["witness"]["publication"]["issuer"]["name"]=="Botany Society"
    changed=dict(rule,publication=dict(rule["publication"],host="other.org"))
    with pytest.raises(ValueError):
        pattern.matches(URL,body,changed)
    with pytest.raises(ValueError):
        pattern.matches(URL,body.replace(b"Botany",b"Another"),rule)


def test_named_native_link_graph_only_dates_its_own_anchors(verify):
    body="""<!DOCTYPE NETSCAPE-Bookmark-file-1>
<!-- This is an automatically generated file. -->
<TITLE>Bookmarks for Research Society</TITLE>
<H1>Bookmarks for Research Society</H1>
<DL><p>
<DT><H3 ADD_DATE="899388863">My web resources</H3>
<DT><A HREF="https://folder.org/">Folder date only</A>
<DT><A HREF="http://first.edu/" ADD_DATE="899388863">First school</A>
<DT><A HREF="http://other.org/" ADD_DATE="899388863" LAST_VISIT="1500000000">Research group</A>
<DT><A HREF="http://new.org/" ADD_DATE="899388863" LAST_MODIFIED="1500000000">Migrated group</A>
</DL>"""
    rows=verify(body)
    assert pattern.qualified_entries(URL,body.encode())==rows
    assert [(r["year"],r["selector"]["hostname"]) for r in rows]==[(1998,"first.edu"),(1998,"other.org")]
    assert all(r["witness"]["publication"]["basis"]=="named_native_bookmark_graph" for r in rows)
    assert rows[1]["witness"]["same_second"]==3
    assert rows[1]["witness"]["visit_seconds"]=="1500000000"
    assert rows[0]["witness"]["add_seconds"]=="899388863"
    for altered in [body.replace(" for Research Society",""),body.replace("automatically","manually"),
                    body.replace("<DL>","<UL>"),body.replace("Society</H1>","Board</H1>")]:
        assert not pattern.qualified_entries(URL,altered.encode())


def test_new_approval_carries_edition_and_paid_publication(verify):
    row,=verify(HEAD+items(1)+"<p>"+DATE+"</p>")
    assert row["witness"]["publication"]["basis"]=="named_directory_masthead"
    sha=row["witness"]["input_sha256"]
    proof=dict(provider="registered",attempt_id="probe",url=URL,sha256=sha)
    entry=dict(row,witness=dict(row["witness"],original_verification=proof))
    spec=dict(source_url=URL,input_sha256=sha,edition_year=1999)
    plan=dict(spec=spec,entries=[entry])
    job=dict(provider="registered",url=URL)
    bound=found.publication_plan(plan,job)
    assert bound["spec"]["source_authority"]=="publisher.edu / Botany Links / named_directory_masthead / 1999"
    assert "source_authority" not in spec
    for change in [dict(url="https://publisher.edu/other"),dict(provider="another"),
                   dict(sha256="f"*64),dict(attempt_id="")]:
        altered=dict(entry,witness=dict(entry["witness"],original_verification=dict(proof,**change)))
        with pytest.raises(ValueError):
            found.publication_plan(dict(plan,entries=[altered]),job)
    with pytest.raises(ValueError):
        found.publication_plan(dict(plan,spec=dict(spec,edition_year=2000)),job)


def test_native_header_may_follow_editor_metadata(verify):
    declaration="<!DOCTYPE NETSCAPE-Bookmark-file-1>"
    header="""<html><!-- This is an automatically generated file. -->
<head><title>Station's Bookmarks</title><meta name="generator" content="editor">"""
    rows="""</head><body><dl><dt><h3 ADD_DATE="899388863">Science</h3>
<dt><a href="https://undated.org/">No date</a>
<dt><a href="https://museum.org/" ADD_DATE="926067592">Museum</a></dl></body></html>"""
    body=header+declaration+rows
    entry,=verify(body)
    assert entry["year"]==1999 and entry["selector"]["hostname"]=="museum.org"
    assert entry["witness"]["publication"]["basis"]=="attributed_native_bookmarks"
    assert entry["selector"]["position"]==[4,4]
    assert not pattern.derive(URL,body.encode(),structure_version=4)[1]
    for changed in [header+"<!-- "+declaration+" -->"+rows,header+declaration*2+rows,
                    header+rows.replace("<dl>",declaration+"<dl>"),
                    body.replace("automatically generated","manually created")]:
        assert not pattern.qualified_entries(URL,changed.encode())


def test_full_catalog_heading_requires_explicit_scope_before_lists(verify):
    stamp="<h5>Last updated and all links verified: January 20, 1999</h5>"
    chapters="<h3>Gardens</h3>"+items(1)+"<h3>Zoos</h3>"+items(1).replace("garden0","zoo")
    assert len(verify(HEAD+stamp+chapters))==2
    assert not verify(HEAD+stamp.replace("all links","other links")+chapters)
    assert not verify(HEAD+chapters+stamp)
    assert not verify(HEAD+"<article>"+stamp+"</article>"+chapters)


def test_editorial_footer_and_contact_are_not_site_entries(verify):
    content="<title>Links</title><h1>Links</h1><h2>Gardens</h2>"+items(2)
    address='<address>Last updated Dec. 15, 1999 <a href="mailto:editor@publisher.edu">Editor</a></address>'
    rows=verify(content+address)
    assert len(rows)==2 and rows[0]["witness"]["publication"]["issuer"]["field"]=="publication_contact"
    assert pattern.qualified_entries(URL,(content+address).encode())==rows
    assert not verify(content+address+items(1))
    assert not verify(content+address.replace("mailto:editor@publisher.edu","https://example.org/"))
    assert not verify(content+"<section>"+address+"</section>")
    assert not verify(content+address.replace("Last updated","Office hours last updated"))


def test_layout_table_explicit_page_date_is_distinct_from_row_date(verify):
    stamp="<table><tr><td><p>This page was last updated on March 4, 2000</p></td></tr></table>"
    body="<title>Society's links</title>"+items(2)+stamp
    assert len(verify(body))==2
    assert not verify(body.replace("This page was ",""))
    assert not verify(body.replace("<table>","<article><table>").replace("</table>","</table></article>"))
    assert not verify(body.replace("This page","This entry"))


@pytest.fixture
def current(verify):
    def run(body):
        rows=verify(body,6)
        assert pattern.derive(URL,body.encode())[1]==rows
        assert pattern.qualified_entries(URL,body.encode())==rows
        return rows
    return run


@pytest.mark.parametrize("address,label",[
    ("https://garden.org:8443/books/v1/chapter/2.html?lang=de#text","花"),
    ("http://garden.org/research/article.pdf","1"),
    ("https://garden.org/data/figure.jpg","A"),
    ("http://garden.org/","http://garden.org/"),
    ("http://www.garden.org/","www.garden.org"),
    ("http://garden.org/","garden.org"),
    ("https://garden.org./","Sponsors"),
    ("https://plants.publisher.edu/local/list.html","Local archive"),
    ("https://publisher.edu/department/","Group"),
    ("https://garden.org/a/b/c/d/e/f/g/h/i/j/k","Home"),
])
def test_v6_original_navigation_is_the_selector(current,address,label):
    anchor=f'<a rel="sponsored" href="{address}">{label}</a>'
    page=HEAD+"<p>"+DATE+"</p><ul><li>"+anchor+"</li></ul>"
    entry,=current(page)
    assert entry["selector"]["reference"]==address
    assert entry["selector"]["hostname"]==pattern.url_host(address)
    assert entry["witness"]["listing"]==label
    assert not pattern.derive(URL,page.encode(),structure_version=5)[1]
    assert not current(page.replace(DATE,"Copyright 1999"))


def test_v6_named_native_export_does_not_depend_on_heading_vocabulary(current):
    body="""<!DOCTYPE NETSCAPE-Bookmark-file-1>
<!-- This is an automatically generated file. -->
<title>Society Garden Collection</title><h1>Society Garden Collection</h1>
<dl><dt><a href="https://one.org/" add_date="899388863">https://one.org/</a>
<dt><a href="https://two.org/" add_date="899388863">2</a>
<dd>Site moved to a new address
<dt><a href="https://three.org/" add_date="899388863" rel="sponsored">花</a>
<dt><a href="https://four.org/" add_date="899388863" last_modified="1500000000">4</a>
<dt><a href="https://five.org/" last_visit="899388863">5</a></dl>"""
    rows=current(body)
    assert [(r["selector"]["hostname"],r["year"]) for r in rows]==[("one.org",1998),("three.org",1998)]
    assert all(r["witness"]["publication"]["basis"]=="named_native_bookmark_graph" for r in rows)
    assert not pattern.qualified_entries(URL,body.replace("automatically","manually").encode())
    assert not current(body.replace("add_date","folder_date"))


def test_v6_topic_or_individual_status_does_not_veto_other_entries(current):
    doc=HEAD.replace("Botany","Advertising")+"<p>"+DATE+"</p>"+items(3)
    assert len(current(doc.replace("Garden 0","Sponsored links")))==3
    assert len(current(doc.replace("Garden 0","Year 2000 compliance")))==3
    for conflict in ("Moved to a new address","Updated 2002","Year 2000","https://other.org/"):
        assert [r["selector"]["hostname"] for r in current(doc.replace("Garden 0",conflict))]==[
            "garden1.org","garden2.org"]
    assert not current(doc.replace(DATE,"Last updated 2018"))
    assert not current(doc.replace("Advertising","Advertising 2018 edition"))


def test_v6_future_publication_is_not_a_global_veto_on_dated_sections(current):
    page=HEAD.replace("Botany","Botany 2018 edition")+"<p>"+DATE+"</p>"+items(1)+(
        "<h2>Historic Garden Links</h2><p>Links verified in 2018</p>"
        "<h2>Society Links</h2><p>Links checked 1998</p>"+items(1).replace("garden0","plant"))
    row,=current(page)
    assert row["selector"]["hostname"]=="plant.org" and row["year"]==1998


def test_v6_never_changes_selectors_of_a_v5_approval(current):
    body=HEAD+"<p>"+DATE+"</p>"+items(2).replace("Garden 1","1")
    old,prior=pattern.derive(URL,body.encode(),structure_version=5)
    assert len(prior)==1 and len(current(body))==2
    assert pattern.matches(URL,body.encode(),old)==prior
    with pytest.raises(ValueError):
        pattern.matches(URL,body.encode(),dict(old,structure_version=6))


@pytest.mark.parametrize("suffix",["info","biz","museum","name","coop","aero"])
def test_delegation_bounds_only_rule_out_early_years(current,suffix):
    doc=HEAD+"<p>Links checked 2001</p>"+items(1).replace(".org/",f".{suffix}/")
    row,=current(doc)
    host=row["selector"]["hostname"]
    assert row["year"]==2001 and not pattern.predates_delegation(host,2001)
    assert pattern.predates_delegation(host,2000)
    assert not current(doc.replace("2001","1999"))
    assert not current(doc.replace("Links checked 2001",""))
    assert not current(doc.replace(f".{suffix}/",".wiki/"))
    assert not pattern.predates_delegation("wiki.subdomain.org",1998)


def test_v6_target_comes_from_the_link_not_its_label_or_path(current):
    page=HEAD+"<p>"+DATE+"</p><ul><li>"+'<a href="http://old.org/2021/page">new.org</a></li></ul>'
    row,=current(page)
    assert row["selector"]["hostname"]=="old.org"
    assert row["selector"]["reference"]=="http://old.org/2021/page"
    assert not pattern.predates_delegation("historic.retiredexample",1999)


@pytest.mark.parametrize("bad",[
    '<a href="https://garden.org/" href="https://other.org/">1</a>',
    '<a href="https://garden.org/">https://www.garden.org/</a>',
    '<a href="https://user@garden.org/">Web</a>',
    '<a href="https://garden.org:99999/">Web</a>',
    '<a href="https://garden.org/out?target=https://elsewhere.org/">Web</a>',
    '<a href="https://garden.org/">Web</a> moved to a new address',
    '<a href="https://garden.org/" hidden>Web</a>',
    '<a href="/internal">https://garden.org/</a>',
])
def test_v6_malformed_ambiguous_or_migrated_record_is_local(current,bad):
    page=HEAD+"<p>"+DATE+"</p><ul><li>"+bad+'</li><li><a href="https://kept.org/">7</a></li></ul>'
    row,=current(page)
    assert row["selector"]["hostname"]=="kept.org"


FOOTER_BODY="""<title>Beacon Web Sites</title><h1>Beacon Web Sites</h1>
<h3>North</h3><dl><dt><a href="https://alpha.example/">Alpha</a></dt></dl>
<h3>South</h3><dl><dt><a href="https://beta.example/">Beta</a></dt></dl>"""
FOOT="""<p>Copyright 1998 Beacon <a href="mailto:test@example.invalid">Editor</a>
<font><strong>Last updated May 8, 1998</strong></font></p>
<p><a href="https://support.example/">Technical support</a></p>"""


def parse_footer(text,version=7):
    return pattern.derive(URL,text.encode(),structure_version=version)


def test_closing_notice_dates_list_not_trailing_navigation():
    rule,rows=parse_footer(FOOTER_BODY+FOOT)
    assert rule and rule["publication"]["basis"]
    assert [(v["year"],v["witness"]["listing"]) for v in rows]==[(1998,"Alpha"),(1998,"Beta")]
    assert all("footer at" in v["witness"]["date_basis"] for v in rows)
    assert pattern.matches(URL,(FOOTER_BODY+FOOT).encode(),rule)==rows
    assert not parse_footer(FOOTER_BODY+FOOT,6)[1]


def test_single_statement_not_duplicated_by_nested_markup():
    page=pattern._Original((FOOTER_BODY+FOOT).encode())
    assert len(list(pattern._footer_date(page,page.parts)))==1


@pytest.mark.parametrize("foot",[
    FOOT.replace("Copyright 1998 Beacon",""),
    FOOT.replace("1998 Beacon","2001 Beacon"),
    FOOT.replace("May 8", "February 31"),
    FOOT.replace("<font>","This section only <font>"),
    FOOT.replace("<font>",'<a href="https://editor.example/"><font>').replace("</font>","</font></a>"),
    "<article>"+FOOT+"</article>",
    FOOT+"<h3>Further listings</h3>",
    FOOT.replace("Last updated","Created in"),
])
def test_no_inference_from_a_local_unbound_or_conflicting_claim(foot):
    assert not parse_footer(FOOTER_BODY+foot)[1]


@pytest.mark.parametrize("title",["Beacon Web Directory — 1999 edition","Beacon Web Links (Issue 1999)",
                                   "1999年版植物网站目录","植物网站目录 1999年第3期"])
def test_published_edition_dates_its_website_list(verify,title):
    body=f"<title>{title}</title><h1>{title}</h1>"+items(2)
    rows=verify(body,8)
    assert [v["year"] for v in rows]==[1999,1999]
    assert all("edition at" in v["witness"]["date_basis"] for v in rows)
    assert pattern.qualified_entries(URL,body.encode())==rows
    assert not verify(body,7)


def test_only_dated_section_inherits_its_edition(verify):
    body=HEAD+"<h2>Garden Links — 1999 edition</h2>"+items(1)+(
        "<h2>News</h2>"+items(1).replace("garden0","news")+
        "<h2>Other links 2000 edition</h2>"+items(1).replace("garden0","other"))
    rows=verify(body,8)
    assert [(v["year"],v["selector"]["hostname"]) for v in rows]==[(1999,"garden0.org"),(2000,"other.org")]


@pytest.mark.parametrize("name",["Links about the 1999 edition","Beacon Web Directory 1999/00 edition",
    "Beacon Web Directory 1999–2001 edition","Beacon Web Links 1999","Beacon Links since 1999",
    "Beacon Web Directory © 1999","Beacon Web Directory 2021 edition"])
def test_edition_not_topic_or_range(verify,name):
    assert not verify(f"<title>{name}</title><h1>{name}</h1>"+items(2),8)


@pytest.mark.parametrize("doc",[
    "<title>Garden Links</title><article><h1>Garden Links 1999 edition</h1></article>",
    "<title>Garden Links</title><h1>Garden Links 1999 edition</h1><h1>Other links</h1>",
    "<title>Links to a book 1999 edition</title><h1>Links to a book 1999 edition</h1>",
    "<title>Garden Links issue #1999</title><h1>Garden Links issue #1999</h1>",
    "<title>Garden Links 1999 edition</title><h1>Garden Links 2000 edition</h1>"])
def test_publication_date_does_not_jump_articles_or_edition_conflicts(verify,doc):
    assert not verify(doc+items(1),8)


def test_observe_before_title_or_date_qualification(tmp_path,monkeypatch):
    import hashlib,zlib
    from creeperman.d140.common import database,decode
    monkeypatch.setattr(found,"DB",tmp_path/"cards.sqlite")
    raw=("正文 Website: https://X.Example.org:8080/a/www.false.org/1998 "
         "1999 www2.second.org user@third.org unnamed.org").encode()
    proof=dict(url=URL,sha256=hashlib.sha256(raw).hexdigest(),attempt_id="physical")
    for _ in range(2):
        found.observe(URL,raw,proof)
    with database(found.DB) as db:
        row,=db.execute("SELECT * FROM original_mentions").fetchall()
        assert row["input_sha256"]==proof["sha256"] and row["attempt"]=="physical"
        data=decode(zlib.decompress(row["positions"]))
        names,years=data["hosts"],data["years"]
    assert set(names)=={"x.example.org","www2.second.org","third.org","unnamed.org"}
    assert names["x.example.org"]==[[raw.index(b"X.Example.org"),"address"]]
    assert names["third.org"][0][1]=="mail" and set(years)=={"1998","1999"}
    assert not pattern.qualified_entries(URL,raw)
    with pytest.raises(ValueError,match="foreign observation"):
        found.observe(URL,raw+b"!",proof)
    assert pattern.observations(b"www.solo.org")[1]=={}
    assert pattern.observations(b"1999 edition")[0]=={}


def test_single_masthead_and_multiple_addresses_per_dated_row(verify):
    doc='<title>Beacon Web Directory</title><p>Last updated 1999</p><ul><li>Sponsored links 1. '+(
        '<a href="https://alpha.org/">Alpha</a> and <a href="http://second.net/x">Beta</a></li></ul>')
    assert not verify(doc,8)
    result=verify(doc,9)
    assert [r["selector"]["hostname"] for r in result]==["alpha.org","second.net"]
    assert pattern.qualified_entries(URL,doc.encode())==result


def test_no_title_vocabulary_needed_for_attributed_dated_list(verify):
    publication='<meta name="publisher" content="Botany Society"><p>Last updated 1999</p>'
    body=publication+items(1)
    assert len(verify(body,9))==1
    assert len(pattern.qualified_entries(URL,body.encode()))==1
    assert not pattern.qualified_entries(URL,items(1).encode())
    assert not pattern.qualified_entries(URL,body.replace("1999","2023").encode())


@pytest.mark.parametrize("tag",["li","p","div"])
@pytest.mark.parametrize("edition,lead",[
    ("1999 edition — Beacon Web Directory","Website: "),
    ("1999 edition — Beacon",""),("1999年版 星辰年鉴","网站：")])
def test_explicit_address_and_publisher_edition_ignore_format(verify,tag,edition,lead):
    addr="https://alpha.example.org:8080/chapter"
    body=('<meta name="publisher" content="Beacon Society">'+f'<title>{edition}</title>'
          f'<{tag}>{lead}<a href="{addr}"><code>{addr}</code></a></{tag}>')
    row,=verify(body,10)
    assert row["year"]==1999 and row["selector"]["hostname"]=="alpha.example.org"
    assert pattern.qualified_entries(URL,body.encode())==[row]
    assert not verify(body,9)
    for altered in ("About the 1999 edition","Links to a book 1999 edition","2003 edition",
                    "1999/2000 edition","© 1999","1999 edition</title><h1>2000 edition</h1><title>"):
        assert not verify(body.replace(edition,altered),10)


def test_edition_identity_does_not_depend_on_duplicating_a_list_tag(verify):
    addr="https://alpha.example.org/"
    title="<title>1999 edition — Beacon Web Directory</title>"
    body=title+f'<p><a href="{addr}">{addr}</a></p>'
    assert not verify(body,9)[0]["witness"]["publication"]["basis"]
    row,=verify(body,10)
    assert row["witness"]["publication"]["basis"]=="named_dated_directory"
    assert pattern.qualified_entries(URL,body.encode())==[row]
    assert not verify(body.replace("<p>","<p>In a discussion of "),10)
    assert not verify(body.replace("<p>","<p>Citation: "),10)
    assert not verify(body.replace("</p>"," moved to another address</p>"),10)


ISSUER='<meta name="publisher" content="Beacon Society">'
ISSUE=ISSUER+'<title>1999 edition - Beacon Magazine</title>'
DIRECTORY_ISSUE=ISSUE.replace("Magazine","Web Directory")
ALPHA='<li>Website: <a href="https://alpha.example.com/">Alpha</a></li>'
OLD_NEW=(ISSUER+'<title>Beacon Web Directory</title><h1>Old Links</h1>'
         '<p>Last updated: January 5, 1999</p><li><a href="https://beta.example.com">Beta</a></li>'
         '<h1>New Links</h1>')
DATED_NEW=OLD_NEW+'<p>Last updated: January 5, 2000</p>'


@pytest.mark.parametrize("body,pairs",[
    (ISSUE+'<h2>Links</h2>'+ALPHA,["alpha1999"]),
    (ISSUE+'<h3>Links</h3>'+ALPHA,["alpha1999"]),
    (DIRECTORY_ISSUE+ALPHA.replace("Alpha","<b>Alpha</b>"),["alpha1999"]),
    (DIRECTORY_ISSUE+ALPHA.replace("Alpha","<small>Alpha</small>"),["alpha1999"]),
    (DIRECTORY_ISSUE+'<li>Website: https://alpha.example.com/</li>',["alpha1999"]),
    (OLD_NEW+ALPHA,["beta1999"]),
    (OLD_NEW.replace("h1","h2")+ALPHA,["beta1999"]),
    (DATED_NEW+ALPHA,["beta1999","alpha2000"]),
    (DATED_NEW.replace("h1","h2")+ALPHA,["beta1999","alpha2000"]),
])
def test_full_edition_and_sibling_scope_against_native_positions(verify,body,pairs):
    rows=verify(body,11)
    assert [r["selector"]["hostname"].split(".")[0]+str(r["year"]) for r in rows]==pairs
    assert pattern.qualified_entries(URL,body.encode())==rows


def test_prior_release_replays_the_exact_approved_positions(verify):
    assert not verify(ISSUE+"<h2>Links</h2>"+ALPHA,10)
    assert not verify(DIRECTORY_ISSUE+ALPHA.replace("Alpha","<u>Alpha</u>"),10)
    assert not verify(DIRECTORY_ISSUE+"<li>Website: https://alpha.example.com/</li>",10)
    assert len(verify(OLD_NEW+ALPHA,10))==2
    assert not verify(DATED_NEW+ALPHA,10)


@pytest.mark.parametrize("title",["Beacon Magazine 1999 issue","Beacon Magazine issue 1999",
                                  "信标杂志 1999 年第四期","信标杂志 1999 年第4期"])
@pytest.mark.parametrize("tag",["li","div","p","article"])
def test_edition_site_fields_and_typography_are_not_templates(verify,title,tag):
    body=(ISSUER+f"<title>{title}</title><h4>Recursos</h4><{tag}>Sitio web: "
          '<mark><a href="https://alpha.example.com/"><small><u>Alpha</u></small></a></mark>'
          f"</{tag}>")
    row,=verify(body,11)
    assert row["selector"]["hostname"]=="alpha.example.com" and row["year"]==1999


def test_visible_and_link_positions_in_one_record(verify):
    body=(ISSUE+'<li>Dirección oficial <code>https://alpha.example.com/</code>, '
          'www.beta.example.com; <a href="https://third.org/">Three</a> https://fourth.edu.</li>')
    rows=verify(body,11)
    assert len(rows)==4 and pattern.qualified_entries(URL,body.encode())==rows
    by_host={r["selector"]["hostname"]:r for r in rows}
    for host,kind,ref in (("alpha.example.com","text_url","https://alpha.example.com/,"),
                          ("www.beta.example.com","literal_www","www.beta.example.com;"),
                          ("fourth.edu","text_url","https://fourth.edu.")):
        entry=by_host[host]
        assert entry["selector"]["position"][0]=="visible_character"
        assert entry["selector"]["reference"]==entry["witness"]["original_url"]==ref
        assert entry["witness"]["reference_kind"]==kind
    assert isinstance(by_host["third.org"]["selector"]["position"][0],int)


def test_index_and_plain_text_cannot_manufacture_a_host_or_date(verify):
    raw=b"root.org:9000/a/www.bad.org?q=https://third.org/ www.real.edu/#www.false.org"
    hosts,years=pattern.observations(raw)
    assert set(hosts)=={"root.org","www.real.edu"} and years=={}
    for item in ("root.org/www.bad.org/", "abc@www.bad.org", "bare.example.org",
                 "Moved to https://bad.org/", "Not a website: https://bad.org/",
                 '<a href="https://alpha.org/">https://other.org/</a>',
                 '<span hidden>https://bad.org/</span>','<script>https://bad.org/</script>'):
        assert not verify(ISSUE+'<li>'+item+'</li>',11)
    for title in ("Beacon Magazine","About the 1999 edition","Links to a book 1999 edition",
                  "Retrospective on the 1999 issue","1999/2000 edition","© 1999"):
        assert not verify(ISSUER+"<title>"+title+"</title>"+ALPHA,11)
    # Editions cannot leak between documents or across articles.
    assert not verify(ISSUER+ALPHA,11)
    assert not verify(ISSUER+"<article><p>"+DATE+"</p></article><article>"+ALPHA+"</article>",11)
    assert len(verify(ISSUE+'<li>Site moved to https://new.org/</li>'+ALPHA,11))==1


def test_observation_cache_reuses_the_same_native_proof(monkeypatch):
    raw=(ISSUE+'<p>https://alpha.example.com/</p>').encode()
    hosts,years=pattern.observations(raw)
    baseline=pattern.derive(URL,raw)
    assert len(baseline[1])==1
    monkeypatch.setattr(pattern,"observations",lambda _:pytest.fail("rescanned authenticated index"))
    assert pattern.derive(URL,raw,observed=(hosts,years))==baseline
    assert pattern.derive(URL,raw,observed={"hosts":hosts,"years":{"1999":years[1999]}})==baseline


def test_nested_heading_inherits_only_its_open_edition(verify):
    body=(ISSUER+"<title>Beacon Magazine</title><h2>Ressources</h2><p>"+DATE+
          "</p><h3>Bibliothèques</h3>"+ALPHA+"<h2>Actualités</h2>"+
          "<h3>Bibliothèques</h3><li>https://other.org/</li>")
    row,=verify(body,11)
    assert row["selector"]["hostname"]=="alpha.example.com"
    assert row["year"]==1999
    article=(ISSUER+"<article><h1>1999 edition — Beacon</h1>"+ALPHA+
             "</article><article><li>https://other.org/</li></article>")
    assert [e["selector"]["hostname"] for e in verify(article,11)]==["alpha.example.com"]


def test_named_edition_identifies_the_work_without_requiring_a_repeated_byline(verify):
    body=ISSUE.removeprefix(ISSUER)+ALPHA
    row,=verify(body,11)
    assert row["witness"]["publication"]["basis"]=="named_edition"
    assert pattern.qualified_entries(URL,body.encode())==[row]
    assert not pattern.qualified_entries(URL,body.replace(" - Beacon Magazine","").encode())


@pytest.mark.parametrize("bad",[
    '<p>Citation: https://bad.org/</p>',
    '<li>Example only: www.bad.org/</li>',
    '<p>Fictional website: https://bad.org/</p>',
    '<p>仅为示例：https://bad.org/</p>',
    '<p>In a discussion of <a href="https://bad.org/">https://bad.org/</a></p>',
    '<li><a href="https://bad.org/">www.old.org/</a></li>',
    '<p>Old address: <a href="https://bad.org/">Now inactive</a></p>',
])
def test_explicit_counterevidence_is_local_to_one_record(verify,bad):
    body=ISSUE+bad+'<p>Dirección oficial <a href="https://alpha.org/">Example Society</a></p>'
    row,=verify(body,11)
    assert row["selector"]["hostname"]=="alpha.org"


def test_literal_www_caption_checks_the_unmodified_hostname(verify):
    body=DIRECTORY_ISSUE+'<li><a href="https://new.org/">www.old.org/</a></li>'
    assert len(verify(body,10))==1
    assert not verify(body,11)
    good=body.replace("https://new.org/", "https://www.old.org/page")
    assert verify(good,11)[0]["selector"]["hostname"]=="www.old.org"


def test_preformatted_address_positions_across_chunks(verify):
    raw=ISSUE+"<pre>"+"".join(f"https://site{i}.org/path/2021/name\n" for i in range(600))+"</pre>"
    rows=verify(raw,11)
    assert len(rows)==600 and all(r["year"]==1999 for r in rows)
    assert len({tuple(r["selector"]["position"]) for r in rows})==600


@pytest.mark.parametrize("tag",["b","strong","div","h1","p","small","em"])
def test_v12_published_issue_line_is_independent_of_wrapper(verify,tag):
    body=f"<{tag}>1999 edition - Beacon Magazine</{tag}>"+ALPHA
    row,=verify(body,12)
    assert row["year"]==1999
    assert row["witness"]["publication"]["document"]=="1999 edition - Beacon Magazine"
    assert pattern.qualified_entries(URL,body.encode())==[row]
    if tag!="h1":
        assert not verify(body,11)


@pytest.mark.parametrize("tag",["p","footer","span","aside","strong","header"])
def test_v12_signature_is_evidence_only_when_visible_and_owned(verify,tag):
    plain="<title>Links</title><p>"+DATE+"</p>"+ALPHA
    signed=plain+f"<{tag}>Published by Beacon Society</{tag}>"
    row,=verify(signed,12)
    assert row["witness"]["publication"]["issuer"]["name"]=="Beacon Society"
    assert pattern.qualified_entries(URL,signed.encode())==[row]
    assert not pattern.qualified_entries(URL,(plain+f"<{tag} hidden>Published by Beacon Society</{tag}>").encode())
    assert not pattern.qualified_entries(URL,(plain+"<li><span>Published by Beacon Society</span></li>").encode())


@pytest.mark.parametrize("title",["Beacon Magazine","Beacon Web Directory","New links in January 1999"])
def test_v12_date_and_navigational_record_survive_named_title_changes(verify,title):
    body=f"<title>{title}</title><p>Last updated January 5, 1999</p>"+ALPHA
    row,=verify(body,12)
    assert row["year"]==1999 and row["selector"]["hostname"]=="alpha.example.com"
    assert pattern.qualified_entries(URL,body.encode())==[row]
    assert not pattern.qualified_entries(URL,body.replace("Last updated","Opening hours").encode())


@pytest.mark.parametrize("field,stamp",[
    ("dc.date.issued","1999"),("dcterms.issued","1999-06"),
    ("article:published_time","1999-06-08T01:03:01Z"),("datePublished","1999-06-08")])
def test_v12_issued_date_is_replayed_at_printed_precision(verify,field,stamp):
    declaration=f'<meta name="{field}" content="{stamp}">'
    body=ISSUER+"<title>Beacon Magazine</title>"+declaration+ALPHA
    assert not verify(body,11)
    row,=verify(body,12)
    assert row["year"]==1999 and stamp in row["witness"]["date_basis"]
    assert not verify(body.replace(stamp,"1999-02-29"),12)
    assert not verify(body.replace(field,"keywords"),12)
    assert not verify(ISSUE+declaration.replace(stamp,"2000")+ALPHA,12)
    assert not verify(ISSUER+"<article>"+declaration+"</article>"+ALPHA,12)


def test_v12_volume_and_issue_are_not_subject_or_range(verify):
    work="Beacon Magazine, Vol. 7, No. 3 (1999)"
    row,=verify("<title>"+work+"</title>"+ALPHA,12)
    assert row["year"]==1999 and work in row["witness"]["date_basis"]
    for name in ("Review of "+work,"Links to "+work,work.replace("1999","1999/2000")):
        assert not verify(ISSUER+"<title>"+name+"</title>"+ALPHA,12)
    for text in ("We cite a 1999 issue","The object is a 1999 edition.",
                 "Book Club reviewed another publication, 1999 edition"):
        assert not verify(ISSUER+"<p>"+text+"</p>"+ALPHA,12)
    for tag in ("footer","aside"):
        assert not verify(ISSUER+f"<{tag}><h1>1999 edition - Beacon</h1></{tag}>"+ALPHA,12)
    late=ISSUER+"<article>"+ALPHA+"</article><b>1999 edition - Other magazine</b>"
    assert not verify(late,12)


def test_v12_multiple_web_positions_survive_before_a_single_award(verify):
    body=ISSUE+ALPHA+ALPHA.replace('com/','com/page')+"<h3>https://alpha.example.com/</h3>"
    old,=verify(body,11)
    rows=verify(body,12)
    assert len(rows)==len({tuple(r["selector"]["position"]) for r in rows})==3
    assert {(_entry(r)[2]) for r in rows}=={_entry(old)[2]}
    assert pattern.qualified_entries(URL,body.encode())==rows
    thumb=ISSUE+ALPHA.replace("Alpha",'<img alt="Alpha" src="image.gif">')
    assert not verify(thumb,11)
    assert verify(thumb,12)[0]["witness"]["listing"]=="Alpha"
    assert not verify(ISSUE+"<footer>"+ALPHA+"</footer>",12)


def test_v12_one_dateline_can_cover_many_actual_addresses(verify):
    addresses='<a href="https://alpha.org">Alpha</a> https://beta.org/'
    body=ISSUER+"<li>Last updated 1999 "+addresses+"</li>"
    assert not verify(body,11)
    rows=verify(body,12)
    assert {r["selector"]["hostname"] for r in rows}=={"alpha.org","beta.org"}
    assert not verify(body.replace("Last updated","This site only, Last updated"),12)
    assert not verify(body.replace("Last updated","Lab opening hours Last updated"),12)
    assert not verify(body.replace("Last updated 1999","Example only: Last updated 1999"),12)
    assert not verify(ISSUE+"<p>alpha.org and beta.org</p>",12)


def test_v12_native_graph_keeps_each_per_anchor_date_without_duplicate_title(verify):
    body=('''<!DOCTYPE NETSCAPE-Bookmark-file-1>
<!-- This is an automatically generated file. -->
<title>Research Society Bookmarks</title><dl>
<dt><span><a href="http://garden.org/" add_date="899388863">Study</a></span>
<dt><a href="http://garden.org/more" add_date="899388863">More</a>
<dt><h3 add_date="899388863">Folder</h3>
<dt><a href="http://undated.org/">No item date</a></dl>''')
    old,=verify(body,11)
    assert not old["witness"]["publication"]["basis"]
    rows=verify(body,12)
    assert len(rows)==2 and pattern.qualified_entries(URL,body.encode())==rows
    assert {r["selector"]["hostname"] for r in rows}=={"garden.org"}
    assert {r["year"] for r in rows}=={1998}
