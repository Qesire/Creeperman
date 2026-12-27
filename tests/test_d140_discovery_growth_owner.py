"""Offline Production Producer tests using only synthetic public finding aids."""
import json
from contextlib import closing
from urllib.parse import urlsplit

import pytest

from creeperman import catalog_relevance, source_frontier, source_page_relevance, source_pages
from creeperman.d140 import catalog, discovery_growth_owner as owner, discovery_growth_runtime as runtime
from creeperman.d140.common import decode, save

PARENT = "https://netpreserve.org/projects/synthetic/"
GRAPH = "https://netpreserve.org/projects/LinkGate/"
TOPIC = "https://webarchiv.cz/en/topic-collections/synthetic"
CSV = TOPIC + "/urls.csv"
KB = "https://lab.kb.nl/dataset/web-collection-test"
REG = "https://lab.kb.nl/sites/default/files/documenten/test_euronet.csv"
HELPS = {PARENT: GRAPH, TOPIC: CSV, KB: REG}
HOSTS = {"netpreserve.org": "netpreserve", "webarchiv.cz": "webarchiv", "lab.kb.nl": "kb",
         "zenodo.org": "zenodo", "api.datacite.org": "datacite"}
POLICY = dict(schema=owner.CONFIG, enabled=True, hosts=sorted(HOSTS), exact_paths=[GRAPH],
              min_scan_s=1, max_scan_s=8)


def make(root):
    seeds, scopes = root / "seeds.json", root / "scopes.json"
    save(seeds, dict(schema=source_frontier.SCHEMA, research_assets=False, seeds=[
        dict(family="synthetic-" + p, provider=p, key='"Synthetic history"') for p in ("zenodo", "datacite")]))
    save(scopes, dict(schema=source_pages.SCHEMA, scopes=[
        dict(host=urlsplit(u).netloc, paths=[urlsplit(u).path], seeds=[u], family="test-" + str(i))
        for i, u in enumerate(HELPS)]))
    routes = {h: dict(provider=p, contract="fixture", requests_max=2, bytes_max=65536,
                      output_max_bytes=65536) for h, p in HOSTS.items()}
    return catalog.Producer(root / "catalog", root / "feed", data_kind="synthetic_fixture",
                            providers=["zenodo", "datacite"], detail_providers=[], seeds=seeds,
                            scopes=scopes, routes=routes, interval=0)


def policy(producer, **overrides):
    save(producer.state / "growth.json", {**POLICY, **overrides}, replace=True)


def retain(producer, *, dated_csv=False):
    assert not producer.tick(lane="project").get("growth")
    with closing(source_frontier.Frontier(producer.path)) as f, f.db:
        pages = source_pages.PageFrontier(f)
        for scope in decode(producer.scopes.read_bytes())["scopes"]:
            root, = scope["seeds"]
            row = f.db.execute("SELECT * FROM page_tasks WHERE url=?", (root,)).fetchone()
            link = HELPS[root]
            anchor = "CSV" if root != PARENT else "Web collection archive"
            body = '<a href="' + link + '">' + anchor + '</a>'
            if dated_csv and link == REG:
                doc = {"@context": "https://schema.org", "@type": "Dataset", "name": "Internet directory collection",
                       "temporalCoverage": "1998/2000",
                       "distribution": {"@type": "DataDownload", "contentUrl": link, "encodingFormat": "text/csv"}}
                body += '<script type="application/ld+json">' + json.dumps(doc) + "</script>"
            assert pages._finish_page(row, scope, "received", 200, {"content-type": "text/html"},
                                      ("<html>" + body + "</html>").encode(), None) == "parsed"


def state(producer):
    with producer.snapshot() as db:
        queries = db.execute("SELECT * FROM tasks WHERE family LIKE 'growth-%'").fetchall()
        pages = db.execute("SELECT * FROM page_tasks WHERE url=?", (GRAPH,)).fetchall()
        q = [r for r in queries if r["state"] == "queued" and catalog_relevance.evaluate(db, r)["allowed"]]
        p = [r for r in pages if r["state"] == "queued" and source_page_relevance.evaluate(db, r)["allowed"]]
        return (len(q), len(p), len(queries), len(pages),
                db.execute("SELECT count(*) FROM source_catalog_seeds").fetchone()[0])


def test_toggle_restart_and_shrink_does_not_replay(tmp_path):
    p = make(tmp_path)
    retain(p)
    p.tick(lane="project")
    assert state(p) == (0, 0, 0, 0, 2)
    cursor = p.cursor.read_bytes()
    policy(p)
    first = p.tick(lane="project")
    assert not first["feed"]
    report = first["growth"]["result"]
    assert report["accounting"] == "discovery_only"
    assert report["catalog"] == 2 and report["pages"] == 1
    assert len(p._setup["searches"]) == 2
    assert set(p._setup["families"]) == {"synthetic-zenodo", "synthetic-datacite", *report["families"]}
    assert "growth-netpreserve-link-graph" in report["families"]
    assert state(p) == (2, 1, 2, 1, 4)
    assert decode((p.state / "growth-status.json").read_bytes()) == first["growth"]
    p = make(tmp_path)
    result = p.tick(lane="project")["growth"]["result"]
    assert result["pages"] == result["catalog"] == 0
    assert state(p) == (2, 1, 2, 1, 4)
    policy(p, hosts=["netpreserve.org", "api.datacite.org"], exact_paths=[])
    p.tick(lane="project")
    assert state(p) == (1, 0, 2, 1, 3)
    policy(p, enabled=False)
    assert p.tick(lane="project")["growth"]["state"] == "disabled"
    assert state(p) == (0, 0, 2, 1, 2)
    assert len(p._setup["families"]) == 2
    policy(p)
    p.tick(lane="project")
    assert state(p) == (2, 1, 2, 1, 4)
    (p.state / "growth.json").unlink()
    p.tick(lane="project")
    assert state(p) == (0, 0, 2, 1, 2)
    assert p.cursor.read_bytes() == cursor
    with p.snapshot() as db:
        assert not db.execute("SELECT 1 FROM attempts").fetchone()
        assert not db.execute("SELECT 1 FROM page_requests").fetchone()


def test_active_scope_admits_native_detail_until_path_is_withdrawn(tmp_path):
    p = make(tmp_path)
    retain(p)
    policy(p)
    p.tick(lane="project")
    family = "growth-netpreserve-link-graph"
    detail = source_frontier.spec("zenodo", "detail", "42")
    detail_id = source_frontier.digest(detail)
    with closing(source_frontier.Frontier(p.path)) as f, f.db:
        f.import_document_bytes(
            b'<a href="https://zenodo.org/records/42">Historical web archive collection</a>',
            "html", GRAPH, family)
        row = f.db.execute("SELECT * FROM tasks WHERE id=?", (detail_id,)).fetchone()
        assert row["state"] == "queued" and catalog_relevance.evaluate(f.db, row)["allowed"]
        picked = f.choose(["zenodo"], None, families=p._setup["families"],
                          search_providers=[], detail_providers=["zenodo"])
        assert picked is not None and picked["id"] == detail_id
    policy(p, exact_paths=[])
    p.tick(lane="project")
    with closing(source_frontier.Frontier(p.path)) as f, f.db:
        assert f.choose(["zenodo"], None, families=p._setup["families"],
                        search_providers=[], detail_providers=["zenodo"]) is None


def _journal_owner(tmp_path, p, lane, *, denials=(), throttled=0, hosts=HOSTS):
    import time

    from d140_support import responses
    from creeperman.d140.discover import Owner

    calls, reports = [], []

    class Control:
        def claim_batch(self, node, request):
            url = request["discovery"].get("url")
            if not url:
                return dict(demand=1, page_hosts=list(hosts))
            host = urlsplit(url).netloc
            calls.append(host)
            if len(calls) <= len(denials):
                return dict(state="cooldown", retry_after_s=denials[len(calls)-1])
            return dict(state="granted", grant=dict(
                source_url=url, provider=HOSTS[host], interval_s=0, expires_at=time.time() + 300,
                requests_max=1, bytes_max=65536, attempt_id=str(len(calls)), grant_id="fixture"))

        def report_batch(self, node, report):
            event = report["discovery"]
            reports.append(event)
            return {"attempt_id": event["attempt_id"]}

    data = (b"User-agent: *\nAllow: /\n" if lane == "pages" else b'{"data":[],"hits":{"hits":[],"total":0}}')
    replies = [(200, {}, data)]
    if throttled:
        replies.insert(0, (429, {"Retry-After": str(throttled)}, b""))
    actual = Owner(tmp_path / "journal", Control(), p, node="fixture", kind=p.kind,
                   lane=lane, opener=responses(*replies))
    return actual, calls, reports


@pytest.mark.parametrize("lane", ["pages", "catalog"])
@pytest.mark.parametrize("denial", ["no_grant", "retry_after"])
@pytest.mark.parametrize("growth", [False, True])
def test_owner_journal_preserves_grant_and_real_cooldown(tmp_path, lane, denial, growth):
    import time

    p = make(tmp_path)
    if growth:
        policy(p)
    actual, calls, reports = _journal_owner(tmp_path, p, lane, denials=(90,) if denial == "no_grant" else (),
                                           throttled=90 if denial == "retry_after" else 0)
    first = actual.tick()
    assert first["requested"] and len(reports) == 1 and not actual.journal.exists()
    assert HOSTS[calls[0]] in p._waits[lane]
    if denial == "retry_after":
        assert len(calls) == 1 and reports[0]["cost"]["retry_after_s"] >= 90
        assert first["retry_after_s"] == 0
        # The durable cooldown must survive loss of the in-process hints.
        p = actual.producer = make(tmp_path)
        assert not p._waits[lane]
        with p.snapshot() as db:
            if lane == "catalog":
                due, = db.execute("SELECT until_epoch FROM cooldown WHERE provider=?", (HOSTS[calls[0]],)).fetchone()
            else:
                due, = db.execute("SELECT until_epoch FROM page_cooldown WHERE host=?", (calls[0],)).fetchone()
            assert due > time.time()
        second = actual.tick()
        assert second["requested"] and len(reports) == 2 and not actual.journal.exists()
    assert len(calls) == 2 and HOSTS[calls[0]] != HOSTS[calls[1]]
    assert bool(p._growth.driver) == growth
    with p.snapshot() as db:
        table = "attempts" if lane == "catalog" else "page_requests"
        assert db.execute("SELECT count(*) FROM " + table).fetchone()[0] == len(reports)
    assert all(event["cost"]["requests"] == 1 for event in reports)
    assert reports[-1]["cost"]["last_status"] == 200


@pytest.mark.parametrize("lane", ["pages", "catalog"])
@pytest.mark.parametrize("first_wait", [5, 120])
def test_idle_owner_observes_short_opening_but_keeps_polling_for_new_supply(tmp_path, monkeypatch, lane, first_wait):
    from types import SimpleNamespace
    from creeperman.d140 import cli

    now = 100
    monkeypatch.setattr(catalog, "time", SimpleNamespace(monotonic=lambda: now))
    p = make(tmp_path)
    actual, calls, reports = _journal_owner(tmp_path, p, lane, denials=(first_wait,), throttled=180,
                                           hosts=["lab.kb.nl", "netpreserve.org"])
    assert actual.tick()["requested"]
    assert len(calls) == 2 and calls[0] != calls[1]
    assert reports[0]["cost"]["retry_after_s"] >= 180
    now += 2
    idle = actual.tick()
    assert len(calls) == 2 and len(reports) == 1 and not actual.journal.exists()
    delay = cli._delay("discover", idle)
    if first_wait == 5:
        assert idle["state"] == "cooldown" and 3 <= delay <= 4
    else:
        assert 30 <= delay <= 40
    now = 100 + first_wait
    assert actual.tick()["requested"]
    assert len(calls) == 3 and calls[-1] == calls[0] and len(reports) == 2
    assert reports[1]["cost"]["last_status"] == 200


def test_long_denials_do_not_postpone_a_newly_permitted_host(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from creeperman.d140 import cli

    now = 100
    monkeypatch.setattr(catalog, "time", SimpleNamespace(monotonic=lambda: now))
    hosts = ["lab.kb.nl", "netpreserve.org"]
    p = make(tmp_path)
    actual, calls, reports = _journal_owner(tmp_path, p, "pages", denials=(120, 180), hosts=hosts)
    delay = cli._delay("discover", actual.tick())
    assert 30 <= delay <= 40 and len(calls) == 2 and not reports
    assert sorted(v[0] for v in p._waits["pages"].values()) == [220, 280]
    now += delay
    hosts.append("webarchiv.cz")
    assert actual.tick()["requested"]
    assert len(calls) == 3 and calls[-1] == hosts[-1] and len(reports) == 1


@pytest.mark.parametrize("dated", [True, False])
def test_csv_requires_original_witness_and_temporal_scope(tmp_path, dated):
    p = make(tmp_path)
    retain(p, dated_csv=dated)
    policy(p)
    result = p.tick(lane="project")
    documents = {row["url"]: row for row in result["growth"]["result"]["files"]}
    assert set(documents) == {CSV, REG}
    assert all(row["filename_hint"]["format_binding"] == "text_links_only" for row in documents.values())
    czech, = documents[CSV]["decisions"]
    assert not czech["allowed"] and czech["reason"] == "target_coverage_unknown"
    assert czech["target_years"] == []
    if dated:
        row, = documents[REG]["decisions"]
        assert row["allowed"] and row["action"] == "consume" and row["format"] == "text"
        assert row["target_years"] == [1998, 1999, 2000]
        line, = (p.directory / result["feed"]).read_bytes().splitlines()
        with p.snapshot() as db:
            source = decode(line)["source"]
            assert source["source_url"] == REG
            assert catalog.verify(source, db)["allowed"]
    else:
        assert documents[REG]["status"] == "source_witness_required" and not result["feed"]
    with p.snapshot() as db:
        assert not db.execute("SELECT 1 FROM page_tasks WHERE url LIKE '%.csv'").fetchone()
        assert not db.execute("SELECT 1 FROM attempts").fetchone()
        assert not db.execute("SELECT 1 FROM page_requests").fetchone()


@pytest.mark.parametrize("bad", [
    dict(hosts=["example.org"]), dict(hosts=["archive95.net"], retained=[]),
    dict(exact_paths=True), dict(exact_paths=[GRAPH + "?token=fake"]), dict(exact_paths=[CSV]),
    dict(hosts=["netpreserve.org"], exact_paths=[TOPIC]), dict(enabled=1), dict(min_scan_s=20), dict(routes={})
])
def test_only_native_hosts_and_explicit_paths(tmp_path, bad):
    p = make(tmp_path)
    p.tick(lane="project")
    with pytest.raises(ValueError):
        owner.options({**POLICY, **bad}, seeds=p._growth_seeds, scopes=p._growth_scopes, routes=p.routes,
                      providers=p.providers, user_agent=p.user_agent)


def test_malformed_change_stops_growth_and_preserves_base(tmp_path):
    p = make(tmp_path)
    retain(p)
    policy(p)
    p.tick(lane="project")
    assert state(p) == (2, 1, 2, 1, 4)
    (p.state / "growth.json").write_text('{"enabled":true,"token":"secret"', encoding="utf-8")
    report = p.tick(lane="project")["growth"]
    assert report["state"] == "invalid" and "secret" not in json.dumps(report)
    assert state(p) == (0, 0, 2, 1, 2)


@pytest.mark.parametrize("scan_s, initial_delay", [(.125, 1), (.5, 2)])
def test_idle_scans_back_off_and_config_change_interrupts_deadline(tmp_path, monkeypatch, scan_s, initial_delay):
    from types import SimpleNamespace

    # The scan cost sets a floor of 4x elapsed time, independent of idle backoff.
    now = 100
    refresh = runtime.Driver.refresh

    def timed_refresh(*args, **kwargs):
        nonlocal now
        result = refresh(*args, **kwargs)
        now += scan_s
        return result

    monkeypatch.setattr(owner, "time", SimpleNamespace(monotonic=lambda: now, time=owner.time.time))
    monkeypatch.setattr(runtime.Driver, "refresh", timed_refresh)
    p = make(tmp_path)
    retain(p)
    policy(p)
    p.tick(lane="project")
    assert p._growth.delay == initial_delay
    with monkeypatch.context() as mp:
        mp.setattr(runtime, "snapshot", lambda _: pytest.fail("repeated full ledger scan"))
        for multiplier in (2, 4, 8, 16):
            now = p._growth.next_scan
            assert not p.tick(lane="project").get("growth")
            assert p._growth.delay == min(8, initial_delay * multiplier)
            assert p._growth.next_scan == now + p._growth.delay
    policy(p, exact_paths=[])
    assert p.tick(lane="project")["growth"]["result"]["active_scopes"] == 0
    assert p._growth.delay == initial_delay


class Gate:
    """Match the owner's unspent journal, wait and receipt semantics."""

    receipt = None
    wait = 0
    cooldown = False

    def __init__(self, root, lane, *, reason="provider_wait"):
        self.journal = root / "claim.json"
        self.lane = lane
        self.reason = reason
        self.page_hosts = list(HOSTS)
        self.calls = []

    def __call__(self, url, **kwargs):
        self.calls.append(urlsplit(url).netloc)
        if len(self.calls) == 1:
            self.wait, self.cooldown = 180, True
            if self.reason == "unconfirmed_grant":
                self.journal.write_text("{}")
            raise catalog.NotReady(180, self.reason)
        assert self.calls[0] != self.calls[-1]
        assert self.wait == 0 and not self.cooldown
        self.receipt = {"provider": HOSTS[self.calls[-1]]}
        if self.lane == "pages":
            return 200, {}, b"User-agent: *\nAllow: /\n"
        return 200, {}, b'{"data":[],"hits":{"hits":[],"total":0}}'


@pytest.mark.parametrize("lane", ["catalog", "pages"])
def test_confirmed_unspent_grant_yields_to_other_provider(tmp_path, lane):
    p = make(tmp_path)
    policy(p)
    gate = Gate(tmp_path, lane)
    p.tick(gate, lane=lane)
    assert len(gate.calls) == 2 and gate.wait == 0
    assert HOSTS[gate.calls[0]] in p._waits[lane]
    with p.snapshot() as db:
        table = "attempts" if lane == "catalog" else "page_requests"
        rows = db.execute("SELECT * FROM " + table).fetchall()
        assert len(rows) == 1 and urlsplit(rows[0]["url"]).netloc == gate.calls[-1]
        assert not db.execute("SELECT 1 FROM cooldown").fetchone()


@pytest.mark.parametrize("reason", ["unconfirmed_grant", "provider_wait"])
@pytest.mark.parametrize("growth", [False, True])
def test_unconfirmed_or_spent_grant_never_rotates(tmp_path, reason, growth):
    p = make(tmp_path)
    if growth:
        policy(p)
    gate = Gate(tmp_path, "catalog", reason=reason)
    if reason == "provider_wait":
        gate.receipt = {"attempt": "previous"}
    with pytest.raises(catalog.NotReady):
        p.tick(gate)
    assert len(gate.calls) == 1 and not p._waits["catalog"]



def test_native_planner_keeps_committed_cursors_without_replaying_old_pool(tmp_path):
    from creeperman import source_query_planner

    p = make(tmp_path)
    retain(p)
    base = owner._planner_key(p, p._setup["families"])

    def read_cursors(db, key):
        return [db.execute("SELECT value FROM settings WHERE key=?", (key + suffix,)).fetchone()[0]
                for suffix in ("", ":files")]

    with closing(source_frontier.Frontier(p.path)) as f:
        prior = source_query_planner.plan_pending(f, p.providers, families=p._setup["families"],
                                                  detail_providers=p.details)
        assert prior["considered"] > 0
        old = read_cursors(f.db, base)
    policy(p)
    p.tick(lane="project")
    expanded = owner._planner_key(p, p._setup["families"])
    assert expanded != base
    with closing(source_frontier.Frontier(p.path)) as f:
        assert read_cursors(f.db, expanded) == old
        fresh = source_query_planner.plan_pending(f, p.providers, families=p._setup["families"],
                                                  detail_providers=p.details)
        assert fresh["considered"] == 0
        assert read_cursors(f.db, base) == old
    policy(p, enabled=False)
    p.tick(lane="project")
    with p.snapshot() as db:
        assert read_cursors(db, base) == old


def test_permitted_page_hosts_remain_binding(tmp_path):
    p = make(tmp_path)
    policy(p)
    gate = Gate(tmp_path, "pages")
    gate.page_hosts = ["webarchiv.cz"]
    with pytest.raises(catalog.NotReady):
        p.tick(gate, lane="pages")
    assert gate.calls == ["webarchiv.cz"]
    with p.snapshot() as db:
        assert not db.execute("SELECT 1 FROM page_requests").fetchone()


def test_malformed_projection_is_local_to_extension(tmp_path, monkeypatch):
    p = make(tmp_path)
    retain(p)
    policy(p)
    p.tick(lane="project")
    assert state(p) == (2, 1, 2, 1, 4)
    monkeypatch.setattr(runtime, "snapshot", lambda _: {})
    policy(p, exact_paths=[])
    report = p.tick(lane="project")["growth"]
    assert report["state"] == "invalid" and report["reason"] == "projection_KeyError"
    assert state(p) == (0, 0, 2, 1, 2)


def test_changed_snapshot_disallows_http_before_new_policy(tmp_path, monkeypatch):
    p = make(tmp_path)
    retain(p)
    policy(p)
    p.tick(lane="project")
    policy(p, exact_paths=[])
    with monkeypatch.context() as mp:
        mp.setattr(runtime, "apply", lambda *_a, **_kw: dict(retry="refresh_discovery_snapshot"))
        result = p.tick(lambda *_a, **_kw: pytest.fail("grant against stale policy"))
        assert result["growth"]["state"] == "retry"
    p.tick(lane="project")
    assert state(p) == (2, 0, 2, 1, 4)
