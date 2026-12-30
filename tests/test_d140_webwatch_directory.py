"""An invented UK HE link table and a local, receipt-bound review packet."""
from contextlib import closing
import hashlib
import json
import sqlite3
from types import SimpleNamespace

import pytest

from creeperman import source_execution, source_review
from creeperman.core import canonical
from creeperman.d140 import directory_edition_flow as flow, directory_editions as editions
from creeperman.d140 import directory_feed, directory_rulebook, historical_review, native, transported
from creeperman.d140 import webwatch_directory as ww
from creeperman.d140.common import fingerprint


STAMP = "Friday, 24th October 1997"
TITLE = "Analysis of Links From Universities and Colleges Institutional Home Pages"
PAGE = f"""<title>{TITLE}</title>
<h1>Background</h1>
<p>On the evening of {STAMP} the WebWatch project, based at UKOLN,
ran a robot which retrieved HTML elements from institutional home pages of UK
University and Colleges, as defined by the HESA list [1]. The robot successfully accessed 158 resources.</p>
<h1>Analysis of Links</h1>
"""
START = """<table>
<caption>Table 1 - Links To JISC Services From Institutional Home Pages</caption>
<tr><th>Service and Nos. of Links</th><th>Linked from</th></tr>
"""
SITE = "http://library.example.org/"
LINK = f'<a href="{SITE}"><tt>{SITE}</tt></a>'


def row(anchor=LINK, name="Example College"):
    return f'<tr><td>Service A - 1 link</td><td>{anchor} "{name}"</td></tr>'


def document(*rows):
    return (PAGE + START + "".join(rows) + "</table>").encode()


def test_webwatch_matches_exact_original_parser_row_only():
    raw = document(row(LINK.replace(SITE, "http://typo.example.org/", 1)), row())
    [entry] = ww.entries(ww.URL, raw)
    witness = entry["witness"]
    assert entry["year"] == 1997 and witness["edition"] == "1997-10-24"
    assert witness["recipe"] == "webwatch-hei-v1" and witness["source_url"] == ww.URL
    assert witness["original_url"] == SITE and STAMP in witness["date_basis"]
    assert "Linked from" in witness["entry_location"]
    task = dict(schema=source_execution.SCHEMA, source_id="webwatch-1997", source_url=ww.URL,
                origin_family="webwatch", format="html",
                input=dict(sha256=hashlib.sha256(raw).hexdigest(), bytes=len(raw)))
    manifest, output = source_execution.parse_bytes(task, raw)
    assert manifest["input"]["sha256"] == witness["input_sha256"]
    rows = [json.loads(line) for line in output.splitlines()]
    [match] = [r["record"] for r in rows if r["record_type"] == "observation"
               and r["record"]["kind"] == "html_reference"
               and source_review.directory_entry_selector(r["record"]) == entry["selector"]]
    assert match["hostname"] == "library.example.org" and match["raw_reference"] == SITE
    assert match["observed_year"] is None and match["year_evidence_for_target"] is False


def test_webwatch_visible_url_cannot_override_another_href():
    other = "http://other.example.org/"
    valid = LINK.replace(SITE, other)
    raw = document(row(LINK.replace(SITE, other, 1)), row(valid))
    [entry] = ww.entries(ww.URL, raw)
    assert entry["selector"]["reference"] == other


@pytest.mark.parametrize("source", [ww.URL+"?page=1", ww.URL.replace("1997", "1998"),
                                    ww.URL.replace("www.ukoln.ac.uk", "example.org")])
def test_webwatch_report_identity(source):
    assert not ww.entries(source, document(row()))


@pytest.mark.parametrize("old,new", [(STAMP, "Friday, 24th October 1998"), (STAMP, ""),
                                     (TITLE, "WebWatch navigation"), ("Linked from", "Linked to"),
                                     ("retrieved", "did not retrieve")])
def test_webwatch_evidence_must_bind_the_crawl_and_direction(old, new):
    assert not ww.entries(ww.URL, document(row()).replace(old.encode(), new.encode()))


@pytest.mark.parametrize("field", [SITE, LINK.replace(SITE, "http://example.org/", 1),
                                    f'<a href="{SITE}">Example</a>', '<nav>'+LINK+'</nav>',
                                    LINK.replace("<a ", "<a hidden "), LINK+LINK,
                                    LINK.replace(SITE, "http://user@library.example.org/")])
def test_webwatch_non_entries(field):
    assert not ww.entries(ww.URL, document(row(field)))


def test_webwatch_no_inheritance_from_a_neighboring_column_or_prose():
    text = f'<tr><td>{LINK}</td><td>No link</td></tr>'
    assert not ww.entries(ww.URL, document(text) + LINK.encode())


def test_webwatch_optional_html_end_tags_keep_original_coordinates_and_roles():
    # The report uses unclosed TD and TR, even for headers, and line breaks
    # inside anchors. The first and last columns may contain other URLs.
    header = START.replace("Table 1 - Links To JISC Services", "Table 5 - Links To Non-Computer Organisations")
    header = header.replace("Service and Nos.", "Resource and Nos.").replace("</tr>", "<th>Comment</th>")
    header = header.replace("<th>", "<td>").replace("</th>", "")
    raw = (PAGE + header + "<TR><TD>None\n<TR><TD>" + LINK + "\n<TD>" +
           LINK.replace("<a ", "<a\n") + '<br>"Sample College"\n<TD>' + LINK + "\n</table>").encode()
    [record] = ww.entries(ww.URL, raw)
    line = raw[:raw.index(b"<a\n")].count(b"\n") + 1
    assert record["selector"]["position"] == [line, 4]
    assert record["witness"]["table"].startswith("Table 5 - ")
    assert record["witness"]["role"] == "linked_from"


def test_webwatch_ambiguous_contexts_are_not_survey_rows():
    raw = document(row())
    for bad in (raw.replace(b"158 resources", b"no resources"),
                raw.replace(b"Table 1", b"Table 5"),
                raw.replace(b"<table>", b"<h1>References</h1><table>"),
                raw.replace(b"<td>", b"<td rowspan=2>", 1),
                raw.replace(b"<table>", b"<table hidden>"),
                document(row(name="")), document(row(LINK + "http://another.example.org/"))):
        assert not ww.entries(ww.URL, bad)


def test_webwatch_b3_adoption_replays_local_receipts_once():
    assert historical_review.ROUTES[ww.RECIPE][:2] == ("B3", "review")
    assert flow.permitted("webwatch", ww.URL)
    root = directory_feed.INDEXES["webwatch"]
    assert not flow.permitted("webwatch", root)
    assert not flow.permitted("webwatch", ww.URL + "?copy")
    release = directory_rulebook.manifest()
    assert release["roots"][root] == "webwatch"
    assert release["recipes"]["webwatch"]["recipe"] == ww.RECIPE
    older = dict(release, recipes={k: v for k, v in release["recipes"].items() if k != "webwatch"},
                 roots={k: v for k, v in release["roots"].items() if k != root})
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript(flow.DDL)
        directory_rulebook.adopt(db, older, fingerprint(older))
        states = ["settled", "outbox", "blocked", "covered", "unmatched"]
        db.executemany("INSERT INTO jobs(aid,family,state) VALUES(?,'webwatch',?)", [(s, s) for s in states])
        db.execute("UPDATE cursor SET last=71")
        assert directory_rulebook.adopt(db, release, fingerprint(release)) == 1
        assert db.execute("SELECT last FROM cursor").fetchone() == (0,)
        assert dict(db.execute("SELECT aid,state FROM jobs")) == {**{s:s for s in states}, "unmatched":"pending"}
        db.execute("UPDATE cursor SET last=72")
        assert directory_rulebook.adopt(db, release, fingerprint(release)) == 0
        assert db.execute("SELECT last FROM cursor").fetchone() == (72,)


def _packet(tmp_path, raw):
    ref = dict(sha256=hashlib.sha256(raw).hexdigest(), bytes=len(raw))
    source = dict(task_id="task", source_id="webwatch-1997", source_url=ww.URL, provider="fixture",
                  origin_family="webwatch", contract="directory-webwatch-v1", format="html",
                  data_kind="recorded", options={})
    parser, output = source_execution.parse_bytes(native.execution_task(source, ref, ww.URL), raw)
    binding = dict(input=ref, url=ww.URL, result=parser["result"], records=parser["stats"]["records"])
    manifest = dict(binding=binding, batch_id="job", task_id="task", attempt_id="attempt", node_id="node",
                    segment=parser["result"], subbatch_index=0, record_start=1,
                    record_count=binding["records"], next_cursor=2)
    task = transported.review_task(source, manifest)
    parser.update(task_sha256=hashlib.sha256(canonical(task)).hexdigest(), evidence_schema=native.SCHEMA)
    path = tmp_path / "parser.jsonl"
    path.write_bytes(output)
    index = SimpleNamespace(verify_sources=lambda: None, contains=lambda year, host: host == "old.example.org")
    context = SimpleNamespace(index=index, binding=dict(id="authority"), data_kind="recorded",
                              tlds={"org"}, policy_sha256="a"*64, rule_version="test")
    receipt = dict(ref, provider="fixture", url=ww.URL, attempt_id="attempt")
    review = dict(input=ref, authority=context.binding, policy_sha256=context.policy_sha256,
                  original_location="fixture", verification_receipt=receipt)
    item = dict(job="job", version="v", task=task, parser=parser, review_manifest=review,
                job_state="parsed", parser_local=True, parser_cache=dict(parser["result"], path=str(path)))
    return dict(packets=[item], body=raw, context=context, frozen="b"*64, reviewer="test", receipt=receipt)


def test_webwatch_direct_review_only_new_source_pages(tmp_path):
    target = LINK.replace("library", "destination")
    raw = document(row().replace("Service A", target), row(), row(LINK.replace("library", "old")),
                   row(LINK.replace("library", "prior")))
    args = _packet(tmp_path, raw)
    prior = {(1997, "prior.example.org"), (1996, "library.example.org")}
    [plan], stats = editions.compile_plans(**args, prior=prior)
    assert stats == dict(matched=4, duplicate=1, baseline=1, accepted=1, proposed=1)
    assert plan["trial"] == "T3" and plan["review_cost"]["requests"] == 0
    [decision] = editions.edition_awards.decisions(args["packets"][0], plan, args["context"], args["frozen"])
    assert (decision["year"], decision["hostname"]) == (1997, "library.example.org")
    witness = decision["evidence"]["witness"]
    assert witness["role"] == "linked_from" and witness["edition"] == "1997-10-24"
    assert witness["original_verification"] == args["receipt"]
    assert "Linked from" in decision["date_locator"] and STAMP in witness["date_basis"]
    plans, replay = editions.compile_plans(**args, prior=prior | {(1997, "library.example.org")})
    assert not plans and replay["accepted"] == 2
    with pytest.raises(ValueError, match="unbound original"):
        editions.compile_plans(**dict(args, body=raw.replace(b"1997", b"1998")), prior=prior)


@pytest.mark.parametrize("elapsed_ns,expected_ms", [(0, None), (200_000, 1), (1_000_000, 1), (1_000_100, 2)])
def test_webwatch_short_review_within_one_windows_tick(tmp_path, monkeypatch, elapsed_ns, expected_ms):
    args = _packet(tmp_path, document(row()))
    ticks = iter([0, elapsed_ns // 2, elapsed_ns // 2, elapsed_ns])
    clock = SimpleNamespace(monotonic=lambda: 0, perf_counter_ns=lambda: next(ticks))
    monkeypatch.setattr(editions, "time", clock)
    if expected_ms is None:
        with pytest.raises(ValueError, match="unmeasured directory review"):
            editions.compile_plans(**args, prior=set())
    else:
        [plan], _ = editions.compile_plans(**args, prior=set())
        assert plan["review_cost"] == dict(requests=0, bytes=0, wall_millis=expected_ms)


def test_second_position_is_usable_after_first_fails(tmp_path, monkeypatch):
    args = _packet(tmp_path, document(row(), row()))
    decisions = editions.edition_awards.decisions
    failed = []

    def verify(packet, plan, context, frozen):
        if not failed:
            failed.append(plan["entries"][0]["selector"]["position"])
            raise ValueError("failed directory qualification")
        return decisions(packet, plan, context, frozen)

    monkeypatch.setattr(editions.edition_awards, "decisions", verify)
    [plan], stats = editions.compile_plans(**args, prior=set())
    assert stats["policy_rejected"] == stats["proposed"] == 1
    assert plan["entries"][0]["selector"]["position"] != failed[0]
    plans, stats = editions.compile_plans(**args, prior={(1997,"library.example.org")})
    assert not plans and stats["duplicate"] == stats["accepted"] == 1
