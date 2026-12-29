"""Small resident control loop. One Frontier owner, separate bounded waits per publisher."""
import json
import os
from pathlib import Path
import shutil
import time
import traceback

from ..locking import collector_lock
from . import directory_engine as engine,directory_forager as probe,directory_found as found,directory_fresh as fresh
from .common import database,decode,require,save,sha


def idle_cleanup(now):
    """Keep selected originals. Expire unsuccessful probes only after a repair window."""
    with database(probe.DB) as db:
        discard = list(db.execute("""SELECT url FROM prospects
                WHERE state IN ('no_rule','filtered','previous','covered') AND updated<?
                AND NOT EXISTS(SELECT 1 FROM rules WHERE rules.url=prospects.url)
                ORDER BY updated LIMIT 256""",(now-2*86400,)))
    deadline=time.monotonic()+8
    for url, in discard:
        if time.monotonic()>=deadline:
            break
        path = found.raw_at(url)
        require(not path.is_symlink() and path.resolve().is_relative_to(probe.INDEXES.resolve()),
                "unexpected probe path")
        if path.exists():
            require(decode(path.read_bytes())["url"]==url,"different expired receipt")
            path.unlink()
        with database(probe.DB,write=True) as db:
            db.execute("UPDATE prospects SET state='expired',updated=? WHERE url=?",(now,url))


def process(owner,operation):
    if operation=="search":
        engine.main()
    elif operation=="probe":
        with collector_lock(probe.H/"probe"):
            print("probe",probe.pass_once(owner),flush=True)
    elif operation=="review":
        with collector_lock(probe.H/"factory"):
            found.feed(owner)
    elif operation=="measure":
        fresh.main()
    elif operation=="expire":
        idle_cleanup(time.time())
    else:
        raise ValueError("unknown action")


def main():
    home=probe.H
    expected=decode((home/"program.json").read_bytes())
    require(expected and all(k.isidentifier() and sha(Path(__file__).parent/(k+".py"))==digest
                             for k,digest in expected.items()),"unqualified edition factory")
    owner = found.NewFlow()
    intervals={"review":30,"measure":90,"search":27,"probe":23,"expire":600}
    due=dict.fromkeys(intervals,0)
    import threading
    stats={}
    guard=threading.Lock()
    stop=threading.Event()
    def step(operation):
        before=time.monotonic()
        try:
            process(owner,operation)
            result=dict(at=time.time(),elapsed=round(time.monotonic()-before,2),ok=True)
        except Exception as error:
            traceback.print_exc()
            result=dict(at=time.time(),error=type(error).__name__,ok=False)
            if operation in ("review","probe"):
                owner.hub=None
        with guard:
            stats[operation]=result
            save(home/"station.json",stats,replace=True)
    def search_loop():
        # Never borrow the Frontier owner for search. Only this thread consumes
        # the planner and the search file lock serializes receipt attribution.
        while not stop.is_set():
            try:
                if not (home/"DRAIN").exists() and not probe.paused() and shutil.disk_usage(home).free>4<<30:
                    step("search")
            except Exception:
                traceback.print_exc()
            stop.wait(intervals["search"])
    due.pop("search")
    with collector_lock(home/"station"):
        thread=threading.Thread(target=search_loop,name="directory-search",daemon=True)
        thread.start()
        try:
            while True:
                if (home/"DRAIN").exists():
                    print("Finished the in-progress step",flush=True)
                    return
                if probe.paused():
                    time.sleep(20)
                    continue
                reserve=shutil.disk_usage(home).free<=4<<30
                operation="expire" if reserve else min(due,key=due.get)
                before=time.monotonic()
                if due[operation]>before:
                    time.sleep(min(10,due[operation]-before))
                    continue
                step(operation)
                due[operation]=time.monotonic()+intervals[operation]
        finally:
            stop.set()
            thread.join(timeout=25)
