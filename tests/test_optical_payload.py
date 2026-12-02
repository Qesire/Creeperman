"""The portable parser and the local SQLite path must publish the same evidence."""
import copy
import hashlib
import json

import pytest

from creeperman import optical_catalog as catalog
from creeperman.source_frontier import Frontier


ROOT = "http://cd.textfiles.com/test-disc/"
LIST = b"""<title>Index of the disc</title>
<a href="Reports/">Reports</a><a href="OLD.GUIDE">News</a>
<a href="X.iso">CD image</a><a href="home.htm">Home</a>"""
HTML = b"""<base href="https://other.example/base/">
<a href="//legacy.example/a?b=c">A&amp;B</a><a href="http://cd.textfiles.com/x">Mirror</a>
<img src="https://logo.example/logo.gif"><a href="ftp://ftp.example/">FTP</a>"""
GUIDE = b"See http://old.example/report)."


def open_frontier(path):
    f = Frontier(path)
    catalog.initialize(f, [ROOT])
    with f.db:
        catalog.register_lead(f, ROOT, snapshot=LIST)
    return f


def apply_next(f):
    task = f.db.execute("SELECT * FROM optical_tasks WHERE state='saved' ORDER BY url LIMIT 1").fetchone()
    body = f.db.execute("SELECT bytes FROM bodies WHERE sha=?", (task["sha"],)).fetchone()[0]
    # Simulate two separate processes separated by JSON on the wire.
    work = json.loads(json.dumps(dict(task)))
    result = json.loads(json.dumps(catalog.parse_payload(work, body)))
    with f.db:
        return catalog.apply_result(f, task, result)


def test_remote_matches_local_tables_and_source_provenance(tmp_path):
    local, remote = (open_frontier(tmp_path / n) for n in ("local.db", "remote.db"))
    try:
        for f, distributed in ((local, False), (remote, True)):
            if distributed:
                apply_next(f)
            else:
                catalog.process_saved(f, 1)
            with f.db:
                catalog.register_response(f, ROOT + "OLD.GUIDE", GUIDE, "text/plain")
                catalog.register_response(f, ROOT + "home.htm", HTML, "text/html")
            if distributed:
                apply_next(f)
                apply_next(f)
            else:
                catalog.process_saved(f, 2)
        def rows(f, table):
            return sorted(tuple(row) for row in f.db.execute(f"SELECT * FROM {table}"))
        for table in ("optical_tasks", "optical_edges", "optical_results", "documents", "observations", "resources"):
            assert rows(local, table) == rows(remote, table), table
        refs = [json.loads(row[-1]) for row in rows(remote, "observations")]
        assert {r["url"] for r in refs} == {"https://legacy.example/a?b=c", "http://old.example/report"}
        assert all(r["observed_year"] is None and r["evidence_tier"] == "B_seed_only" for r in refs)
    finally:
        local.close()
        remote.close()


def test_invalid_wire_content_has_no_partial_effects(tmp_path):
    f = open_frontier(tmp_path / "nodes.db")
    try:
        row = f.db.execute("SELECT * FROM optical_tasks WHERE url=?", (ROOT,)).fetchone()
        with pytest.raises(ValueError, match="fingerprint"):
            catalog.parse_payload(row, b"other")
        parsed = catalog.parse_payload(row, LIST)
        for bad in (["../elsewhere/", "directory", "1:1"], ["/absolute/", "directory", "1:1"],
                    ["x%2fetc/", "directory", "1:1"], ["x.iso", "member", "1:1"],
                    ["ok/", "directory", {"observed_year": 1999}]):
            value = copy.deepcopy(parsed)
            value["entries"].append(bad)
            with pytest.raises(ValueError), f.db:
                catalog.apply_result(f, row, value)
        with pytest.raises(ValueError), f.db:
            catalog.apply_result(f, row, {**parsed, "source_sha256": "0" * 64})
        assert catalog.summary(f)["task_states"] == {"saved": 1}
        assert catalog.summary(f)["edge_kinds"] == {}
        assert apply_next(f)[0] == "expanded"
        with f.db:
            catalog.register_response(f, ROOT + "home.htm", HTML, "text/html")
        row = f.db.execute("SELECT * FROM optical_tasks WHERE url=?", (ROOT + "home.htm",)).fetchone()
        parsed = catalog.parse_payload(row, HTML)
        for bad in (["https://another.example/", "1:0", "http://different.example/", ""],
                    ["https://x.example/", "no locator", "https://x.example/"],
                    ["file:///tmp/abc", "1:0", "file:///tmp/abc"]):
            with pytest.raises(ValueError), f.db:
                catalog.apply_result(f, row, {**parsed, "references": [*parsed["references"], bad]})
        assert catalog.summary(f)["reference_observations"] == 0
    finally:
        f.close()


def test_bad_json_daemon_and_directory_results_are_serializable(tmp_path):
    raw = b'{"entries":[{"href":"good/","type":"directory"},{}]}'
    task = dict(url=ROOT, root=ROOT, sha=hashlib.sha256(raw).hexdigest(), kind="directory",
                content_type="local:optical-listing")
    result = catalog.parse_payload(task, raw)
    assert result["state"] == "invalid" and result["entries"] == [] and result["error"]


def test_optical_representative_is_order_independent_and_old_views_upgrade(tmp_path):
    expected = []
    for order in ((1, 2), (2, 1)):
        f = open_frontier(tmp_path / f"order-{order[0]}.db")
        try:
            with f.db:
                catalog.register_lead(f, ROOT, snapshot=b'<title>Index of disc</title><a href="1.txt">1</a><a href="2.txt">2</a>')
            apply_next(f)
            for i in order:
                with f.db:
                    catalog.register_response(f, ROOT + f"{i}.txt", b"Read at http://old.example/item.", "text/plain")
                apply_next(f)
            witnesses = sorted(r[0] for r in f.db.execute("SELECT body FROM observations"))
            assert len(witnesses) == 2 and witnesses[0] != witnesses[-1]
            expected.append(f.db.execute("SELECT body FROM resources").fetchone()[0])
            assert expected[-1] == witnesses[-1]
            # Emulate upgrading an existing last-writer-wins node.
            with f.db:
                f.db.execute("UPDATE resources SET body=?", (witnesses[0],))
                f.db.execute("DELETE FROM settings WHERE key='optical_resource_tiebreak'")
            catalog.initialize(f)
            assert f.db.execute("SELECT body FROM resources").fetchone()[0] == expected[-1]
        finally:
            f.close()
    assert expected[0] == expected[1]


def test_single_pass_article_preserves_heading_area_and_early_html_base_syntax(tmp_path):
    f = open_frontier(tmp_path / "legacy.db")
    try:
        apply_next(f)
        raw = (b'<base href="https://legacy.example/root/"><area href="https:///menu">'
               b'<a href="HTTP://OTHER.EXAMPLE/catalog">Site <em>directory</em></a>'
               b'<script src="https://static.example/js"></script>')
        url = ROOT + "home.htm"
        with f.db:
            catalog.register_response(f, url, raw, "text/html")
        assert apply_next(f) == ("parsed", None, 2)
        witnesses = {r["url"]: r for row in f.db.execute("SELECT body FROM observations") if (r := json.loads(row[0]))}
        assert witnesses["https://legacy.example/menu"]["raw_reference"] == "https:///menu"
        assert witnesses["HTTP://OTHER.EXAMPLE/catalog"]["anchor_text"] == "Site directory"
        with f.db:
            catalog.register_response(f, url, b'<h2>403 Forbidden</h2><a href="https://fake.example">x</a>', "text/html")
        assert apply_next(f) == ("invalid", "error page", 0)
    finally:
        f.close()


def test_local_cpu_releases_writer_for_second_worker(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from creeperman import optical_leases

    db = tmp_path / "hybrid.sqlite"
    f = open_frontier(db)
    try:
        optical_leases.initialize(f)
        with f.db:
            catalog.register_lead(f, ROOT + "second/", snapshot=b"<title>Index of second</title>")
        inside, resume = Event(), Event()
        original = catalog.parse_payload
        def paused(task, body):
            inside.set()
            assert resume.wait(5)
            return original(task, body)
        monkeypatch.setattr(catalog, "parse_payload", paused)
        def local():
            conn = Frontier(db)
            try:
                return catalog.process_saved(conn, 1)
            finally:
                conn.close()
        with ThreadPoolExecutor(1) as pool:
            running = pool.submit(local)
            try:
                assert inside.wait(5)
                f.db.execute("PRAGMA busy_timeout=500")
                [task] = optical_leases.claim(f, "remote")
                assert task["url"] == ROOT + "second/"
            finally:
                resume.set()
            assert running.result(timeout=5)["directories"] == 1
    finally:
        f.close()


def test_hybrid_small_cutoff_before_hub_initialization_and_after(tmp_path):
    from creeperman import optical_leases

    small = b"<title>Index of /</title>"
    for deployed in (False, True):
        f = open_frontier(tmp_path / f"cutoff-{deployed}.sqlite")
        try:
            if deployed:
                optical_leases.initialize(f)
            with f.db:
                catalog.register_lead(f, ROOT + "tiny/", snapshot=small)
                catalog.register_lead(f, ROOT + "threshold/", snapshot=small + b" ")
            cut = len(small) + 1
            got = catalog.process_saved(f, 4, only_deferred=True, local_below_bytes=cut)
            assert got["directories"] == got["processed"] == 1
            states = dict(f.db.execute("SELECT url,state FROM optical_tasks"))
            assert states[ROOT + "tiny/"] == "expanded" and states[ROOT + "threshold/"] == "saved"
        finally:
            f.close()


def test_overlapping_roots_use_same_child_edition_in_either_completion_order(tmp_path):
    inner = ROOT + "issue/"
    shared = inner + "pages/site.htm"
    for i, order in enumerate(((ROOT, inner), (inner, ROOT))):
        f = Frontier(tmp_path / f"overlap-{i}.sqlite")
        try:
            catalog.initialize(f, [ROOT, inner])
            with f.db:
                catalog.register_lead(f, ROOT, snapshot=b'<h1>Index of all</h1><a href="issue/pages/site.htm">site</a>')
                catalog.register_lead(f, inner, snapshot=b'<h1>Index of issue</h1><a href="pages/site.htm">site</a>')
            for source in order:
                row = f.db.execute("SELECT t.*, b.bytes FROM optical_tasks t JOIN bodies b ON b.sha=t.sha WHERE url=?",
                                   (source,)).fetchone()
                with f.db:
                    catalog.apply_result(f, row, catalog.parse_payload(row, row["bytes"]))
            child = f.db.execute("SELECT root,depth FROM optical_tasks WHERE url=?", (shared,)).fetchone()
            assert tuple(child) == (inner, 2)
            parents = {r[0] for r in f.db.execute("SELECT parent FROM optical_edges WHERE child=?", (shared,))}
            assert parents == {ROOT, inner}
            # Adding a more specific edition later preserves the recorded root
            # of this original. A future child can receive that new edition.
            with f.db:
                catalog.register_response(f, shared, b'<a href="http://old.example/">Old</a>', "text/html")
            apply_next(f)
            catalog.initialize(f, [inner + "pages/"])
            assert f.db.execute("SELECT root FROM optical_tasks WHERE url=?", (shared,)).fetchone()[0] == inner
            record = json.loads(f.db.execute("SELECT body FROM observations").fetchone()[0])
            assert record["source_locator"]["edition_root"] == inner
        finally:
            f.close()
