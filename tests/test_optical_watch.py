import json
from datetime import datetime
import os
from pathlib import Path
import subprocess
import sys
import time

import pytest

from creeperman.optical_watch import main, read_config, status
from creeperman.process_state import child_processes


ROOT = "http://cd.textfiles.com/amigaacs/"


def test_default_split_and_single_disk_without_hub(tmp_path):
    from contextlib import closing
    from creeperman import optical_catalog, optical_fetch
    from creeperman.source_frontier import Frontier

    cfg = tmp_path / "optical.json"
    cfg.write_text(json.dumps({"roots": [ROOT]}))
    config = read_config(cfg)
    assert config["parse_mode"] == "hybrid" and config["remote_min_bytes"] == 65536
    assert config["intake_limit"] == config["local_limit"] == 32 and config["saved_high_water"] == 128
    assert config["daily_budget"] is None and config["seed_roots"] is True
    with closing(Frontier(tmp_path / "db")) as f:
        optical_catalog.initialize(f, [ROOT])
        with f.db:
            optical_catalog.register_lead(f, ROOT, snapshot=b"<h1>Index of Disc</h1>".ljust(65536))
        result = optical_fetch.tick(f, fetch=None, user_agent="tester", daily_budget=0,
                                    parse_mode=config["parse_mode"], remote_min_bytes=config["remote_min_bytes"])
        assert result["processed"]["directories"] == 1 and result["next_ready_at"] is None


def test_node_frontier_override_consumes_new_source_instead_of_stale_config(tmp_path):
    from contextlib import closing
    from creeperman.source_frontier import Frontier

    root = "https://mirror.example.org/observed-edition/"
    source = tmp_path / "new-source.sqlite"
    with closing(Frontier(source)) as producer, producer.db:
        producer.import_document_bytes(b"<h1>Index of edition</h1>", "html", root, "observed")
        producer.import_document_bytes(f'<a href="{root}">Internet directory</a>'.encode(),
                                       "html", "https://catalog.example.org/inventory", "observed")
    cfg = tmp_path / "optical.json"
    cfg.write_text(json.dumps({"roots": [root], "source_db": "missing-old-source.sqlite",
                               "daily_budget": 0, "seed_roots": False}))
    db, beat = tmp_path / "optical.sqlite", tmp_path / "heartbeat.json"
    main(["--db", str(db), "once", "--config", str(cfg), "--source-db", str(source),
          "--heartbeat", str(beat)])
    result = status(db, beat)
    assert result["last_heartbeat"]["source_db"] == str(source)
    assert result["last_heartbeat"]["last_tick"]["source_handoff"]["delivered"] == 1
    assert result["queue"]["task_states"] == {"expanded": 1}
    assert result["latest_requests"] == []
    assert not (tmp_path / "missing-old-source.sqlite").exists()


def test_research_optical_scopes_resume_only_open_inventory_and_preserve_completed_tasks(tmp_path):
    from contextlib import closing
    from creeperman import optical_catalog
    from creeperman.source_frontier import Frontier

    cfg = tmp_path / "optical.json"
    cfg.write_text(json.dumps({"roots": [ROOT], "daily_budget": 0}))
    seeds = tmp_path / "seeds.json"
    seeds.write_text(json.dumps({"schema": "source-frontier-v1", "seeds": [], "research_assets": "assets.json"}))
    new_root = "https://mirror.example.org/unconsumed/"
    operations = [{"kind": "optical_inventory", "status": state, "url": url,
                   "operator": "directory-v1", "scope": "observed-edition"} for state, url in
                  (("open", new_root), ("closed", "https://mirror.example.org/closed/"),
                   ("resume_retained_inventory", "https://mirror.example.org/partial/"))]
    manifest = {"schema": "historical-source-assets-v1", "assets": [
        {"id": "observed", "family": "optical", "citations": [new_root], "operations": operations}]}
    assets = tmp_path / "assets.json"
    assets.write_text(json.dumps(manifest))
    db, beat = tmp_path / "optical.sqlite", tmp_path / "heartbeat.json"
    args = ["--db", str(db), "once", "--config", str(cfg), "--research-seeds", str(seeds),
            "--heartbeat", str(beat)]
    main(args)
    with closing(Frontier(db)) as f:
        assert {r[0] for r in f.db.execute("SELECT url FROM optical_tasks")} == {ROOT, new_root}
        with f.db:
            optical_catalog.register_lead(f, new_root, snapshot=b"<h1>Index of edition</h1>")
        optical_catalog.process_saved(f, 1)
    main(args)
    assert status(db, beat)["queue"]["task_states"] == {"expanded": 1, "queued": 1}
    operations[0]["status"] = "closed"
    assets.write_text(json.dumps(manifest))
    main(args)
    final = status(db, beat)
    assert final["last_heartbeat"]["active_roots"] == [ROOT]
    assert final["queue"]["task_states"] == {"expanded": 1, "queued": 1}
    assert final["queue"]["active_task_states"] == {"queued": 1}
    assert final["latest_requests"] == []


@pytest.mark.parametrize("feed", ["manifest", "catalog"])
def test_saved_high_water_preserves_unadmitted_offers(tmp_path, feed):
    from contextlib import closing
    from creeperman import optical_catalog, optical_leases, optical_watch
    from creeperman.source_frontier import Frontier

    root = "https://mirror.example.org/edition/"
    urls = [root + f"d{i}/" for i in range(3)]
    listing = b"<h1>Index of Disc</h1>"
    cfg = tmp_path / "optical.json"
    cfg.write_text(json.dumps({"roots": [root], "inputs": ["manifest.jsonl"] if feed == "manifest" else [],
                               "source_db": "producer.sqlite", "parse_mode": "remote", "saved_high_water": 1}))
    config = read_config(cfg)
    if feed == "manifest":
        (tmp_path / "manifest.jsonl").write_text("".join(
            json.dumps({"url": url, "snapshot": "disc.html"}) + "\n" for url in urls))
        (tmp_path / "disc.html").write_bytes(listing)
    else:
        with closing(Frontier(config["source_db"])) as producer, producer.db:
            for url in urls:
                producer.import_document_bytes(listing, "html", url, "synthetic listings")
            page = "".join(f"<a href='{url}'>Internet directory for disc</a>" for url in urls)
            producer.import_document_bytes(page.encode(), "html", "https://metadata.example.org/editions", "catalog")
    with closing(Frontier(tmp_path / "db")) as f:
        optical_catalog.initialize(f, [root])
        optical_leases.initialize(f)
        for i in range(3):
            progressed, _ = optical_watch.cycle(f, config, None, streaming=True)
            assert progressed
            assert not optical_watch.cycle(f, config, None, streaming=True)[0]
            states = optical_catalog.summary(f)["task_states"]
            assert states["saved"] == 1 and states.get("expanded", 0) == i
            item, = optical_leases.claim(f, "desk", limit=1)
            outcome = optical_catalog.parse_payload(item, item["body"])
            claim = {k: item[k] for k in ("url", "sha", "token")}
            optical_leases.complete(f, "desk", [{**claim, "result": outcome}])
        assert optical_catalog.summary(f)["task_states"] == {"expanded": 3}


def test_slow_acquisition_keeps_serving_manifest_and_concurrent_enqueue(tmp_path, monkeypatch):
    pytest.importorskip("protego")
    from concurrent.futures import ThreadPoolExecutor
    from contextlib import closing
    import hashlib
    import sqlite3
    from threading import Event
    from creeperman import optical_catalog, optical_fetch, optical_watch
    from creeperman.source_frontier import Frontier

    cfg, manifest = tmp_path / "optical.json", tmp_path / "input.jsonl"
    cfg.write_text(json.dumps({"roots": [ROOT], "inputs": [manifest.name], "daily_budget": 2, "idle_seconds": 60}))
    db, heartbeat, stop = [tmp_path / name for name in ("db", "heartbeat", "stop")]
    manifest.write_bytes(b"")
    with closing(Frontier(db)) as f:
        optical_catalog.initialize(f, [ROOT])
        optical_catalog.register_lead(f, ROOT)
        outcome = optical_fetch.tick(f, fetch=lambda url: (404, {}, b""), user_agent="tester", daily_budget=2,
                                     now=time.time() - 10)
        assert outcome["last_state"] == "robots_ready"
    entered, release = Event(), Event()
    body = b"<h1>Index of locally retained Disc</h1><a href='AmigaReport/'>AmigaReport/</a>"
    def fetch(url):
        assert url == ROOT
        entered.set()
        assert release.wait(12)
        return 503, {"retry-after": "123"}, b""
    monkeypatch.setattr(optical_fetch, "make_fetcher", lambda agent: fetch)
    with ThreadPoolExecutor(max_workers=2) as pool:
        follower = pool.submit(optical_watch.consume, db, cfg, heartbeat, stop)
        try:
            assert entered.wait(5)
            # The producer and the explicit enqueue CLI run while the sole
            # physical GET is blocked. A local witness supersedes its URL.
            pool.submit(main, ["--db", str(db), "enqueue", "--config", str(cfg), ROOT + "another/"]).result(5)
            (tmp_path / "disc.html").write_bytes(body)
            manifest.write_text(json.dumps({"url": ROOT, "snapshot": "disc.html"}) + "\n")
            until = time.monotonic() + 5
            with closing(sqlite3.connect(db)) as observer:
                while time.monotonic() < until:
                    if observer.execute("SELECT state FROM optical_tasks WHERE url=?", (ROOT,)).fetchone() == ("expanded",):
                        break
                    time.sleep(.02)
                assert observer.execute("SELECT state FROM optical_tasks WHERE url=?", (ROOT + "AmigaReport/",)).fetchone() == ("queued",)
                assert observer.execute("SELECT count(*) FROM optical_requests WHERE ended IS NULL").fetchone()[0] == 1
        finally:
            stop.touch()
            release.set()
            follower.result(12)
    with closing(sqlite3.connect(db)) as conn:
        assert conn.execute("SELECT state,sha FROM optical_tasks WHERE url=?", (ROOT,)).fetchone() == (
            "expanded", hashlib.sha256(body).hexdigest())
        assert conn.execute("SELECT count(*) FROM optical_requests").fetchone()[0] == 2
        assert conn.execute("SELECT state,http_status FROM optical_requests ORDER BY id DESC LIMIT 1").fetchone() == ("superseded", 503)
        assert conn.execute("SELECT until FROM optical_waits WHERE key='cd.textfiles.com'").fetchone()[0] > time.time() + 100


@pytest.mark.parametrize("mode,cutoff", [("local", 1), ("remote", 65536), ("hybrid", 8*1024**2+1),
                                        ("hybrid", -1), ("hybrid", True)])
def test_remote_min_bytes_requires_valid_hybrid_split(tmp_path, mode, cutoff):
    cfg = tmp_path / "optical.json"
    cfg.write_text(json.dumps({"roots": [ROOT], "parse_mode": mode, "remote_min_bytes": cutoff}))
    with pytest.raises(ValueError, match="remote_min_bytes"):
        read_config(cfg)


def wait_for(heartbeat, process, predicate):
    until = time.monotonic() + 20
    while time.monotonic() < until:
        if process.poll() is not None:
            pytest.fail("optical follower exited before its stop signal")
        if heartbeat.exists():
            try:
                beat = json.loads(heartbeat.read_bytes())
            except (PermissionError, FileNotFoundError):
                continue
            if predicate(beat):
                return beat
        time.sleep(0.07)
    pytest.fail("optical follower did not reach the expected queue state")


def test_follower_reuses_eight_lists_and_wakes_for_ten_urls(tmp_path):
    config, inputs = tmp_path / "optical.json", tmp_path / "leads.jsonl"
    config.write_text(json.dumps({"roots":[ROOT], "inputs":[inputs.name], "daily_budget":0, "seed_roots": False,
                                 "idle_seconds":1, "local_limit":2}), encoding="utf8")
    db, beat, stop = (tmp_path / name for name in ("frontier.sqlite", "heartbeat.json", "stop"))
    raw = '<h1>Index of Disc</h1><a href="AmigaReport/">AmigaReport/</a><a href="manual.txt">Guide</a>'
    listing = tmp_path / "saved.html"
    listing.write_text(raw, encoding="utf8")
    inputs.write_text("".join(json.dumps({"url":ROOT + f"disc{i}", "snapshot":listing.name})+"\n"
                              for i in range(8)), encoding="utf8")
    args = [sys.executable, "-m", "creeperman.optical_watch", "--db", str(db), "follow", "--config",
            str(config), "--heartbeat", str(beat), "--stop-file", str(stop)]
    env = {**os.environ, "PYTHONPATH":str(Path(__file__).resolve().parents[1] / "src")}
    with subprocess.Popen(args, env=env) as proc:
        try:
            before = wait_for(beat, proc, lambda b: b["state"]=="waiting" and
                              b["queue"]["task_states"].get("expanded")==8)
            assert before["queue"]["task_states"]["queued"] == 16
            with inputs.open("a", encoding="utf8") as new:
                new.writelines(ROOT+f"new{i}\n" for i in range(10))
            after = wait_for(beat, proc, lambda b: b["state"]=="waiting" and
                             b["queue"]["task_states"].get("queued")==26)
            assert before["pid"] == proc.pid or before["pid"] in child_processes(proc.pid)
            assert after["pid"] == before["pid"] and after["tick"] > before["tick"]
            assert after["last_directory_expanded_utc"] == before["last_directory_expanded_utc"]
            assert after["last_tick"]["consumer"]["requests_today"] == 0
        finally:
            stop.touch()
            proc.wait(timeout=12)
    assert status(db, beat)["last_heartbeat"]["state"]=="stopped"
    main(["--db",str(db),"once","--config",str(config),"--heartbeat",str(beat)])
    current = status(db, beat)
    assert current["queue"] == after["queue"] and current["latest_requests"]==[]
    assert current["last_heartbeat"]["state"] == "completed_once"


def test_direct_directory_handoff_matches_current_edition(tmp_path):
    config = tmp_path / "consumer.json"
    config.write_text(json.dumps({"roots":[ROOT]}))
    db = tmp_path / "frontier.sqlite"
    args = ["--db",str(db),"enqueue","--config",str(config)]
    main(args + [ROOT + "Disc1", ROOT + "Disc1/"])
    with pytest.raises(ValueError):
        main(args + [ROOT+"DoNotPersist",ROOT+"manual.iso"])
    assert status(db, tmp_path/"no-heartbeat")["queue"]["task_states"] == {"queued":1}


def test_locked_heartbeat_does_not_interrupt_directory_consumption(tmp_path, monkeypatch):
    from creeperman import optical_watch

    path = tmp_path / "heartbeat.json"
    optical_watch.publish(path, {"tick": 1})
    replace = os.replace
    def sharing_violation(source, destination):
        error = PermissionError("heartbeat read handle")
        error.winerror = 32
        raise error
    monkeypatch.setattr(optical_watch.os, "replace", sharing_violation)
    monkeypatch.setattr(optical_watch.time, "sleep", lambda seconds: None)
    optical_watch.publish(path, {"tick": 2})
    assert json.loads(path.read_bytes()) == {"tick": 1}
    monkeypatch.setattr(optical_watch.os, "replace", replace)
    optical_watch.publish(path, {"tick": 3})
    assert json.loads(path.read_bytes()) == {"tick": 3}


def test_remote_completion_advances_followers_progress_without_fetching(tmp_path):
    from contextlib import closing
    from creeperman import optical_catalog, optical_leases
    from creeperman.source_frontier import Frontier

    cfg = tmp_path / "optical.json"
    cfg.write_text(json.dumps({"roots": [ROOT], "inputs": ["input.jsonl"], "parse_mode": "remote",
                               "daily_budget": 0, "idle_seconds": 1}))
    (tmp_path / "input.jsonl").write_text(json.dumps({"url": ROOT, "snapshot": "disc.html"}) + "\n")
    (tmp_path / "disc.html").write_bytes(b"<h1>Index of Disc</h1><a href='AmigaReport/'>AmigaReport/</a>")
    db, heartbeat, stop = (tmp_path / name for name in ("db", "heartbeat", "stop"))
    args = [sys.executable, "-m", "creeperman.optical_watch", "--db", str(db), "follow", "--config",
            str(cfg), "--heartbeat", str(heartbeat), "--stop-file", str(stop)]
    with subprocess.Popen(args) as proc:
        try:
            wait_for(heartbeat, proc, lambda b: b["state"] == "waiting" and
                     b["queue"]["task_states"].get("saved") == 1)
            with closing(Frontier(db)) as f:
                optical_leases.initialize(f)
                job, = optical_leases.claim(f, "desk")
                result = optical_catalog.parse_payload(job, job["body"])
                report = {k: job[k] for k in ("url", "sha", "token")}
                assert optical_leases.complete(f, "desk", [{**report, "result": result}])[0]["status"] == "committed"
            after = wait_for(heartbeat, proc, lambda b: b["last_remote_parse_utc"] is not None and
                             b["queue"]["task_states"] == {"expanded": 1, "queued": 1})
            assert abs(datetime.fromisoformat(after["last_directory_expanded_utc"]).timestamp()
                       - datetime.fromisoformat(after["last_remote_parse_utc"]).timestamp()) < 0.1
            assert after["last_http_attempt_utc"] is None
        finally:
            stop.touch()
            proc.wait(timeout=12)


def test_empty_queue_heartbeat_reports_exhaustion_and_upstream_budget():
    from creeperman.optical_watch import activity, stamp

    observed = 30000
    history = {"last_progress_utc": stamp(3000), "last_http_attempt_utc": stamp(3135)}
    queue = {"task_states": {"expanded": 279}}
    report = {"consumer": {"idle_reason": "queue_empty", "requests_today": 279, "daily_budget": 384}}
    result = activity(queue, report, {"state": "disabled"}, history, now=observed)
    assert result["state"] == "queue_exhausted" and result["work_active"] is False
    assert result["last_progress_age_seconds"] == 7.5 * 3600
    assert result["last_http_attempt_age_seconds"] == observed - 3135
    upstream = {"state": "budget_exhausted", "last_tick": {"attempted": 0, "daily_budget": 120,
                                                           "requests_today": 120, "idle_reason": "budget_exhausted"}}
    result = activity(queue, report, upstream, history, now=observed)
    assert result["state"] == "upstream_budget_exhausted" and result["work_active"] is False
    assert result["pending_tasks"] == 0


def test_explicit_roots_are_seeded_once_and_completed_progress_survives_restart(tmp_path):
    from contextlib import closing
    from creeperman import optical_catalog, optical_watch
    from creeperman.source_frontier import Frontier

    cfg, db, beat = (tmp_path / name for name in ("optical.json", "db", "heartbeat.json"))
    cfg.write_text(json.dumps({"roots": [ROOT], "daily_budget": 0}))
    optical_watch.consume(db, cfg, beat, None, once=True)
    assert optical_watch.status(db, beat)["queue"]["task_states"] == {"queued": 1}
    with closing(Frontier(db)) as f:
        with f.db:
            optical_catalog.register_lead(f, ROOT, snapshot=b"<h1>Index of Disc</h1>")
        optical_catalog.process_saved(f, 1)
        completed = optical_watch.progress_history(f.db)["last_progress_utc"]
    # Even with the heartbeat removed, completion times come from the database.
    beat.unlink()
    optical_watch.consume(db, cfg, beat, None, once=True)
    final = optical_watch.status(db, beat)
    assert final["queue"]["task_states"] == {"expanded": 1}
    assert final["last_progress_utc"] == completed
    assert final["last_heartbeat"]["last_progress_utc"] == completed
    assert final["activity"]["state"] == "queue_exhausted"
    assert final["activity"]["work_active"] is False
