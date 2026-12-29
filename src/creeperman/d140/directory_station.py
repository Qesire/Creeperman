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
        pins = probe.peer_pins(db)
        discard = [r for r in discard if r[0] not in pins]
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
            print("probe",probe.pass_once(owner,scan=False),flush=True)
    elif operation=="peers":
        with collector_lock(probe.H/"probe"):
            result=probe.scan_paid()
            print("peers",result,flush=True)
            return bool(result.get("pending"))
    elif operation=="review":
        with collector_lock(probe.H/"factory"):
            return found.feed(owner)
    elif operation=="measure":
        fresh.main()
    elif operation=="checkpoint":
        from . import directory_checkpoint
        directory_checkpoint.run(probe.H)
    elif operation=="validation":
        from . import directory_validation
        decision=directory_validation.station_tick(probe.H,limit=3,wall_seconds=4.0)
        save(probe.H/"validation.json",decision,replace=True)
    elif operation=="expire":
        idle_cleanup(time.time())
    else:
        raise ValueError("unknown action")


def next_search_delay(home, now, limit):
    """Wake on the first available authorized clock. Intake rechecks every limit."""
    path=home/"engines.json"
    if not path.is_file():
        return limit
    limits=decode(path.read_bytes())
    month=time.strftime("%Y-%m", time.gmtime(now))
    due=[]
    for name in engine.ENGINES:
        row=limits.get(name,{})
        if name=="mwmbl" and row.get("month")==month and row.get("count",0)>=900:
            continue
        due.append(row.get("next",0)-now)
    return min(limit,max(3,min(due,default=limit)))


def main():
    home=probe.H
    expected=decode((home/"program.json").read_bytes())
    require(expected and all(k.isidentifier() and sha(Path(__file__).parent/(k+".py"))==digest
                             for k,digest in expected.items()),"unqualified edition factory")
    owner = found.NewFlow()
    intervals={"review":30,"measure":90,"search":27,"probe":23,"peers":60,"validation":60,"expire":600}
    due=dict.fromkeys(intervals,0)
    import threading
    stats={}
    guard=threading.Lock()
    stop=threading.Event()
    def step(operation):
        before=time.monotonic()
        try:
            backlog = bool(process(owner,operation))
            result=dict(at=time.time(),elapsed=round(time.monotonic()-before,2),ok=True,backlog=backlog)
        except Exception as error:
            traceback.print_exc()
            result=dict(at=time.time(),error=type(error).__name__,ok=False)
            if operation in ("review","probe"):
                owner.hub=None
        with guard:
            stats[operation]=result
            save(home/"station.json",stats,replace=True)
        return result.get("backlog",False)
    def search_loop():
        # Never borrow the Frontier owner for search. Only this thread consumes
        # the planner and the search file lock serializes receipt attribution.
        while not stop.is_set():
            delay=intervals["search"]
            try:
                if not (home/"DRAIN").exists() and not probe.paused() and shutil.disk_usage(home).free>4<<30:
                    step("search")
                    delay=next_search_delay(home,time.time(),delay)
            except Exception:
                traceback.print_exc()
            stop.wait(delay)
    def verify_loop():
        while not stop.wait(60):
            try:
                if not (home/"DRAIN").exists() and not probe.paused() and shutil.disk_usage(home).free>4<<30:
                    step("checkpoint")
            except Exception:
                traceback.print_exc()
    due.pop("search")
    with collector_lock(home/"station"):
        thread=threading.Thread(target=search_loop,name="directory-search",daemon=True)
        verification=threading.Thread(target=verify_loop,name="directory-verifier",daemon=True)
        thread.start()
        verification.start()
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
                busy=step(operation)
                delay=8 if operation in ("review","peers") and busy else intervals[operation]
                due[operation]=time.monotonic()+delay
        finally:
            stop.set()
            thread.join(timeout=25)
            verification.join(timeout=40)
