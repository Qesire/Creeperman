"""Replay the two recorded Amiga ACS listings through a live, network-disabled optical follower."""
import argparse
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time


REPO = Path(__file__).resolve().parents[1]
ROOT = "http://cd.textfiles.com/amigaacs/"
DISC = ROOT + "amigaacs01/"
DISC_SHA = "cc929c2bfe120d19f406b49a921b4b6860dc43804b214fb686f19602904ba128"


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def stage(source, directory, filename, url, sha):
    body = source.read_bytes()
    require(hashlib.sha256(body).hexdigest() == sha, f"unexpected listing digest for {url}")
    (directory / filename).write_bytes(body)
    return {"url": url, "snapshot": filename, "body_sha256": sha}, len(body)


def append(manifest, entry):
    with manifest.open("ab") as out:
        out.write((json.dumps(entry) + "\n").encode("ascii"))


def until_waiting(process, heartbeat, expanded):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"follower exited early with {process.returncode}")
        if heartbeat.is_file():
            state = json.loads(heartbeat.read_text(encoding="utf-8"))
            if (state["state"] == "waiting" and state["queue"]["task_states"].get("expanded") == expanded):
                require(state["pid"] == process.pid, "heartbeat did not originate from this follower")
                return state
        time.sleep(0.1)
    raise TimeoutError(f"follower did not park after expanding {expanded} listings")


def inspect(database):
    with closing(sqlite3.connect(database)) as db:
        def grouped(sql, *parameters):
            return dict(db.execute(sql, parameters))
        fingerprint = hashlib.sha256()
        for query in ("SELECT url,kind,state,sha FROM optical_tasks ORDER BY url",
                      "SELECT parent,sha,child,locator,kind FROM optical_edges ORDER BY parent,sha,child,locator",
                      "SELECT doc,state,reference_count FROM optical_results ORDER BY doc"):
            for row in db.execute(query):
                fingerprint.update((json.dumps(row) + "\n").encode("utf-8"))
        edges_by_listing = [
            grouped("SELECT kind,count(*) FROM optical_edges WHERE parent=? GROUP BY kind", u)
            for u in (ROOT, DISC)]
        return {
            "queue_fingerprint_sha256": fingerprint.hexdigest(),
            "root_edges_by_kind": edges_by_listing[0],
            "disc_edges_by_kind": edges_by_listing[1],
            "task_states": grouped("SELECT state,count(*) FROM optical_tasks GROUP BY state"),
            "task_kinds": grouped("SELECT kind,count(*) FROM optical_tasks GROUP BY kind"),
            "disc_task_identities": db.execute(
                "SELECT count(*) FROM optical_tasks WHERE rtrim(url,'/')=rtrim(?,'/')", (DISC,)).fetchone()[0],
            "disc_states": grouped(
                "SELECT state,count(*) FROM optical_tasks WHERE rtrim(url,'/')=rtrim(?,'/') GROUP BY state", DISC),
            "root_to_disc_edges": db.execute(
                "SELECT count(*) FROM optical_edges WHERE parent=? AND child=?", (ROOT, DISC)).fetchone()[0],
            "network_requests": db.execute("SELECT count(*) FROM optical_requests").fetchone()[0],
            "parsed_snapshots": db.execute("SELECT count(*) FROM optical_results").fetchone()[0],
            "intake_issues": db.execute("SELECT count(*) FROM optical_intake_issues").fetchone()[0],
            "reference_observations": db.execute(
                "SELECT coalesce(sum(reference_count),0) FROM optical_results").fetchone()[0],
        }


def replay(root_snapshot, disc_snapshot):
    roots = json.loads((REPO / "audit/catalogue_roots_20261202.json").read_text(encoding="utf-8"))
    historic = next(r for r in roots["roots"] if r["url"].rstrip("/") == ROOT.rstrip("/"))
    with tempfile.TemporaryDirectory(prefix="creeperman-optical-replay-") as tmp:
        work = Path(tmp)
        root_row, root_bytes = stage(root_snapshot, work, "root.html", ROOT, historic["body_sha256"])
        disc_row, disc_bytes = stage(disc_snapshot, work, "disc.html", DISC, DISC_SHA)
        manifest = work / "incoming.jsonl"
        append(manifest, root_row)
        cfg, database = work / "watch.json", work / "frontier.sqlite"
        cfg.write_text(json.dumps({"roots": [ROOT], "inputs": [manifest.name], "idle_seconds": 1,
                                   "daily_budget": 0}), encoding="utf-8")
        stop, heartbeat = work / "stop", work / "heartbeat.json"
        command = [sys.executable, "-B", "-m", "creeperman.optical_watch", "--db", str(database)]
        options = ["--config", str(cfg), "--heartbeat", str(heartbeat)]
        env = dict(os.environ, PYTHONPATH=str(REPO / "src"))
        process = subprocess.Popen([*command, "follow", *options, "--stop-file", str(stop)], env=env)
        try:
            until_waiting(process, heartbeat, 1)
            first = inspect(database)
            require(first["root_edges_by_kind"] == {"directory": 11}
                    and first["root_to_disc_edges"] == 1 and first["disc_states"] == {"queued": 1},
                    "the root must enqueue its eleven observed disc editions before receiving the disc snapshot")
            append(manifest, disc_row)
            until_waiting(process, heartbeat, 2)
            second = inspect(database)
            require(second["disc_edges_by_kind"].get("directory") == 26
                    and sum(second["disc_edges_by_kind"].values()) == 42
                    and second["disc_task_identities"] == 1 and second["disc_states"] == {"expanded": 1}
                    and second["parsed_snapshots"] == 2 and second["network_requests"] == 0
                    and second["intake_issues"] == 0, "disc descendants, queue identity or budget mismatch")
        finally:
            stop.touch()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
                raise
        require(process.returncode == 0, "follower did not stop cleanly")
        # A producer can redeliver a previously supplied URL and body after a restart.
        append(manifest, disc_row)
        subprocess.run([*command, "once", *options], env=env, check=True, stdout=subprocess.DEVNULL)
        require(inspect(database) == second, "restart/redelivery changed the durable queue or counted a request")
        return {
            "scope": "Offline replay of two publisher responses through the normal optical_watch follow and once commands",
            "root_listing": {"url": ROOT, "sha256": root_row["body_sha256"], "bytes": root_bytes,
                             "prior_receipt": "audit/catalogue_roots_20261202.json"},
            "disc_listing": {"url": DISC, "sha256": DISC_SHA, "bytes": disc_bytes},
            "after_root": first, "after_disc": second,
            "same_follower_consumed_late_disc": True, "restart_and_redelivery_idempotent": True,
            "production_worker_observed": False, "qualified_new_eed": None,
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root-snapshot", required=True, type=Path)
    parser.add_argument("--disc-snapshot", required=True, type=Path)
    args = parser.parse_args()
    print(json.dumps(replay(args.root_snapshot, args.disc_snapshot), ensure_ascii=False, indent=2))
