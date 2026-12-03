import json

import pytest

from creeperman.source_frontier import Frontier, SCHEMA, spec


def zenodo_frontier(tmp_path):
    frontier = Frontier(tmp_path / "source.sqlite")
    frontier.init({"schema": SCHEMA, "seeds": [
        {"family": "web-archive", "provider": "zenodo", "action": "detail", "key": "100"}]})
    return frontier


def version_body(number):
    return json.dumps({"id": number, "metadata": {"title": "Historical web archive"}, "files": []}).encode()


def test_concept_redirect_has_separate_requests_and_exact_version_identity(tmp_path):
    f = zenodo_frontier(tmp_path)
    calls = []

    def fetch(url):
        calls.append(url)
        return (302, {"location": "/api/records/200"}, b"redirect") if url.endswith("/100") else (200, {}, version_body(200))

    result = f.run(providers=["zenodo"], limit=2, interval=0, fetch=fetch)
    assert calls == ["https://zenodo.org/api/records/100", "https://zenodo.org/api/records/200"]
    assert result["attempted_this_run"] == 2 and result["parsed_this_run"] == 1
    assert [tuple(row) for row in f.db.execute("SELECT http_status,status FROM attempts ORDER BY rowid")] == [(302, "redirected"), (200, "parsed")]
    assert json.loads(f.db.execute("SELECT body FROM resources").fetchone()[0])["identity"] == "200"
    assert f.run(providers=["zenodo"], limit=1, interval=0, fetch=fetch)["attempted_this_run"] == 0
    f.close()


def test_retained_redirect_is_recovered_without_changing_old_receipt(tmp_path):
    f = zenodo_frontier(tmp_path)
    task = f.db.execute("SELECT * FROM tasks").fetchone()
    with f.db:
        f.db.execute("UPDATE tasks SET state='http_error' WHERE id=?", (task["id"],))
        sha = f.put_body(b"old redirect response")
        f.db.execute("""INSERT INTO attempts(task_id,started,ended,status,http_status,url,sha,headers,family,provider)
            VALUES(?,?,?,?,?,?,?,?,?,?)""", (task["id"], "2026-01-01T00:00:00+00:00", "2026-01-01T00:00:01+00:00",
            "http_error", 302, "https://zenodo.org/api/records/100", sha,
            json.dumps({"location": "https://zenodo.org/api/records/200"}), "web-archive", "zenodo"))
    before = dict(f.db.execute("SELECT * FROM attempts WHERE task_id=?", (task["id"],)).fetchone())
    calls = []

    def fetch(url):
        calls.append(url)
        return 200, {}, version_body(200)

    f.run(providers=["zenodo"], limit=1, interval=0, fetch=fetch)
    assert calls == ["https://zenodo.org/api/records/200"]
    assert dict(f.db.execute("SELECT * FROM attempts WHERE task_id=?", (task["id"],)).fetchone()) == before
    assert f.recover_redirects() == 0
    f.close()


@pytest.mark.parametrize("location", ["https://other.example.org/api/records/200", "http://zenodo.org/api/records/200",
    "https://user:password@zenodo.org/api/records/200", "https://zenodo.org:8443/api/records/200",
    "/api/records/200?access_token=secret", "/api/records/200#fragment", "/records/200", "/api/records/100"])
def test_redirect_does_not_guess_or_leave_exact_public_api_origin(tmp_path, location):
    f = zenodo_frontier(tmp_path)
    calls = []

    def fetch(url):
        calls.append(url)
        return 302, {"location": location}, b""

    result = f.run(providers=["zenodo"], limit=2, interval=0, fetch=fetch)
    assert len(calls) == 1 and result["parsed_this_run"] == 0
    assert result["task_states"] == {"http_error": 1}
    f.close()


def test_redirect_loop_terminates_at_existing_tasks(tmp_path):
    f = zenodo_frontier(tmp_path)
    calls = []

    def fetch(url):
        calls.append(url)
        target = "200" if url.endswith("/100") else "100"
        return 302, {"location": "/api/records/" + target}, b""

    result = f.run(providers=["zenodo"], limit=10, interval=0, fetch=fetch)
    assert len(calls) == 2 and result["task_states"] == {"redirected": 2}
    f.close()


def test_redirect_target_obeys_provider_rate_reservation(tmp_path):
    f = zenodo_frontier(tmp_path)
    calls = []

    def fetch(url):
        calls.append(url)
        return 302, {"location": "/api/records/200"}, b""

    fetch.catalog_limits = {("zenodo", "*"): (60, "fixture provider rate")}
    result = f.run(providers=["zenodo"], limit=2, interval=0, fetch=fetch)
    assert len(calls) == 1 and result["task_states"] == {"redirected": 1, "queued": 1}
    f.close()


def test_non_source_attachments_keep_receipts_without_work_graph_expansion(tmp_path):
    f = Frontier(tmp_path / "source.sqlite")
    f.init({"schema": SCHEMA, "seeds": [{"family": "web-archive", "provider": "ia", "action": "detail", "key": "fixture"}]})
    raw = json.dumps({"metadata": {"identifier": "fixture", "title": "Historical web archive"}, "files": [
        {"name": "cover.jpg"}, {"name": "fixture_meta.xml"}, {"name": "crawl.cdxj.gz"}]}).encode()
    f.run(providers=["ia"], limit=1, interval=0, fetch=lambda url: (200, {}, raw))
    assert f.db.execute("SELECT count(*) FROM observations").fetchone()[0] == 4
    assert f.db.execute("SELECT count(*) FROM resources").fetchone()[0] == 4
    assert f.db.execute("SELECT count(*) FROM discovery_nodes WHERE kind='artifact'").fetchone()[0] == 1
    assert f.db.execute("SELECT bytes FROM bodies").fetchone()[0] == raw
    assert f.db.execute("SELECT count(*) FROM discovery_batches").fetchone()[0] == 0
    f.close()
