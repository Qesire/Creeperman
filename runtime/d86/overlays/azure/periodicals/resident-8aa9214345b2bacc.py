"""Sealed Azure OCR. Check readiness in the launch process, then time each HTTP phase."""
import time
BOOT = time.monotonic()
from collections import Counter
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import sqlite3
import sys

PRIOR_WORKER = "6e5d67d3812c9ee243a6ad6218bbf224ff2ef6304976a41ff7fae7703e4a6f07"
FIRST = "a4b0fc8e796d840b6ce78b59ce497dd3ca9465c2e1a3a7e93129b88fd299881b"
OLD_COUNT = 4800


def checked(p, digest):
    if not p.is_file() or p.resolve(strict=True) != p:
        raise ValueError("unsafe worker input")
    raw = p.read_bytes()
    if sha256(raw).hexdigest() != digest:
        raise ValueError("changed worker input")
    return raw


def load(root, extra, seal):
    legacy = extra/"legacy.py"
    env = {"__name__": "original_extension"}
    exec(compile(checked(legacy, PRIOR_WORKER), str(legacy), "exec"), env)
    manifest = json.loads(checked(extra/"release.json", seal))
    if (list(manifest["append"]) != [FIRST, manifest["new"]] or manifest["rows"] <= OLD_COUNT
            or manifest["previous"] != "6a646916edb66632b73133296bc902a18ece79ff68882855eb75ff7fcc119c6c"):
        raise ValueError("unexpected plan order or previous seal")
    return env["load"](root, extra, seal)


"""Keep every due edition in the sealed plan. Shift slots toward productive series."""
SCHEDULER = 'az-series-v1'
IDAHO = 'the_times_news_idaho_newspaper'
CYCLE = 'INININNL'


def mixed_due(db, plan, now, cut=OLD_COUNT):
    from collections import deque
    done = {x for x, in db.execute('SELECT id FROM done')}
    cooling = {x for x, in db.execute('SELECT id FROM retry WHERE after_at>?', (now,))}
    skip = done | cooling
    lanes = {k: deque() for k in 'INL'}
    for i, row in enumerate(plan):
        if row['id'] in skip:
            continue
        group = 'L' if i < cut else ('I' if row['series'] == IDAHO else 'N')
        lanes[group].append(row)
    # The persisted count is unchanged across --check, pauses and retries.
    # An exhausted priority lane returns slots to the other new editions.
    cursor = len(done)
    while any(lanes.values()):
        queue = lanes[CYCLE[cursor % len(CYCLE)]] or lanes['N'] or lanes['L'] or lanes['I']
        yield queue.popleft()
        cursor += 1

from urllib.parse import urljoin


class Phase:
    """Bounded by this round's request cap. No identifiers, cookies or URLs."""
    def __init__(self):
        self.status = Counter()
        self.requests = self.ok = self.redirects = self.decoded = 0
        self.redirect_s = self.header_s = self.body_s = self.failed_connect_s = 0.0
        self.totals, self.headers, self.first_chunk = [], [], []

    def metrics(self):
        out = dict(calls=len(self.totals), ok=self.ok, requests=self.requests, statuses=dict(self.status),
                   redirects=self.redirects, decoded_bytes=self.decoded,
                   network_s=round(sum(self.totals), 4), redirect_s=round(self.redirect_s, 4),
                   header_s=round(self.header_s, 4), body_s=round(self.body_s, 4),
                   no_headers_s=round(self.failed_connect_s, 4))
        # Nearest rank. Header and first chunk latency use only the final hop.
        for name, times in (('call', self.totals), ('header', self.headers),
                            ('first_chunk', self.first_chunk)):
            if times:
                ordered = sorted(times)
                for pct in (50, 95):
                    out[f'{name}_p{pct}_s'] = round(ordered[(len(times)*pct-1)//100], 4)
        return out


class RoundTransport:
    def __init__(self, lane, session, *, now=time.monotonic, sleep=time.sleep):
        self.lane, self.session = lane, session
        self.now, self.sleep = now, sleep
        self.last = None
        self.waited = self.network = 0.0
        self.calls = self.redirects = self.received = 0
        self.phases = {name: Phase() for name in ('metadata', 'ocr')}
        self.start = now()

    def settle(self):
        if self.last is None:
            return
        start = self.now()
        deadline = self.last + 3.0
        while (remaining := deadline - self.now()) > 0:
            self.sleep(remaining)
        self.waited += self.now() - start

    def get(self, url, limit):
        # Every new edition starts with its catalogue request. Redirects and the
        # body of the same edition follow the original archive client semantics.
        meta = url.startswith('https://archive.org/metadata/')
        phase = self.phases['metadata' if meta else 'ocr']
        if meta:
            self.settle()
        started = self.now()
        try:
            for _ in range(6):
                if not self.lane.allowed(url):
                    raise ValueError('archive only')
                self.session.cookies.clear()
                self.calls += 1
                phase.requests += 1
                hop = self.now()
                headers_at = None
                redirect = False
                try:
                    with self.session.get(url, timeout=(6, 20), stream=True, allow_redirects=False,
                                          headers={'User-Agent': 'PeriodicalHistory/1.0'}) as resp:
                        headers_at = self.now()
                        phase.status[str(resp.status_code)] += 1
                        redirect = resp.status_code in (301, 302, 303, 307, 308)
                        if redirect:
                            phase.redirects += 1
                            self.redirects += 1
                            url = urljoin(url, resp.headers['Location'])
                            continue
                        if resp.status_code != 200:
                            raise self.lane.Status(resp.status_code)
                        if int(resp.headers.get('Content-Length') or 0) > limit:
                            raise ValueError('too large')
                        buf = bytearray()
                        for part in resp.iter_content(65536):
                            if not buf and part:
                                phase.first_chunk.append(self.now() - hop)
                            self.received += len(part)
                            phase.decoded += len(part)
                            if len(buf) + len(part) > limit:
                                raise ValueError('too large')
                            buf.extend(part)
                    phase.ok += 1
                    return bytes(buf)
                finally:
                    end = self.now()
                    if headers_at is None:
                        phase.failed_connect_s += end - hop
                    elif redirect:
                        phase.redirect_s += end - hop
                    else:
                        phase.header_s += headers_at - hop
                        phase.headers.append(headers_at - hop)
                        phase.body_s += end - headers_at
            raise ValueError('redirect limit')
        finally:
            self.last = self.now()
            self.network += self.last - started
            phase.totals.append(self.last - started)

    def metrics(self):
        elapsed = self.now() - self.start
        return dict(requests=self.calls, redirects=self.redirects, body_bytes=self.received,
                    round_s=round(elapsed, 3), network_s=round(self.network, 3),
                    spacing_s=round(self.waited, 3),
                    other_s=round(elapsed - self.waited - self.network, 3),
                    version='az-phases-v1', **{name:p.metrics() for name,p in self.phases.items()})


def ready(db, plan, now):
    if db.execute("SELECT 1 FROM done WHERE body IS NOT NULL LIMIT 1").fetchone():
        return True
    if db.execute("SELECT 1 FROM control WHERE name='provider_stop'").fetchone():
        return False
    # Even if a retry overlaps a done record, this is an upper bound on the
    # number of covered IDs. The verified plan has unique identifiers.
    done = db.execute('SELECT count(*) FROM done').fetchone()[0]
    cooling = db.execute('SELECT count(*) FROM retry WHERE after_at>?', (now,)).fetchone()[0]
    if done + cooling < len(plan):
        return True
    return next(mixed_due(db, plan, now), None) is not None


DROP = Path('/etc/systemd/system/creeperman-periodicals.service.d/95-ocr-resident.conf')
LANE = '6ca6f5a60811bf7a73df765b744ae6559defae2535234f606dffa53c75a76d56'


def watchdog():
    """Ping only at a round boundary. A stalled item cannot keep the worker alive."""
    import socket
    if (os.environ.get('WATCHDOG_USEC') != '420000000' or
            int(os.environ.get('WATCHDOG_PID', os.getpid())) != os.getpid()):
        raise RuntimeError('wrong watchdog')
    addr = os.environ['NOTIFY_SOCKET']
    if addr.startswith('@'):
        addr = '\0' + addr[1:]
    elif not addr.startswith('/'):
        raise ValueError("notify socket")
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as s:
        s.settimeout(2)
        s.sendto(b'WATCHDOG=1', addr)


def current(drop, pin):
    expected = {'61-extend.conf', '75-ocr-mixed.conf', '89-ocr-weighted.conf',
                '91-ocr-series.conf', '93-ocr-phases.conf', '95-ocr-resident.conf'}
    try:
        return (not drop.is_symlink() and {p.name for p in drop.parent.iterdir()} == expected and
                pin.encode() in drop.read_bytes())
    except FileNotFoundError:
        return False


def resources(root):
    for name in ("state.sqlite3", "state.sqlite3-shm", "state.sqlite3-wal", "state.sqlite3-journal",
                 "lock", "last.json", "last.tmp", "pause"):
        if (root/name).is_symlink():
            raise ValueError("redirected state path")
    free = next(x for x in Path("/proc/meminfo").read_text().splitlines() if x.startswith("MemAvailable:"))
    if (root/"pause").exists() or shutil.disk_usage(root).free < 4*1024**3 or int(free.split()[1]) < 166*1024:
        return False
    return True


def guarded(db, plan, ok):
    for row in mixed_due(db, plan, time.time()):
        if not ok() or db.execute("SELECT 1 FROM control WHERE name='provider_stop'").fetchone():
            return
        yield row


def resident(root, seal, mode, lock, active, ping):
    dbpath = root/"state.sqlite3"
    inbox = root.parent/"recall/inbox"
    extra = root / 'mix-0a13bffb65432e6a-6e078e5fec26'
    seq = 0
    while True:
        start = BOOT if not seq else time.monotonic()
        if not mode:
            if not active():
                return 0
            ping()
        checked(root/'creeperman/recall_offline.py',LANE)
        plan, labels = load(root, extra, seal)
        verified = time.monotonic()
        if mode == '--verify':
            print("verified", len(plan), seal)
            return 0
        if not resources(root):
            return 1 if mode else 0
        if not dbpath.is_file():
            raise ValueError("missing original receipts")
        with closing(sqlite3.connect(dbpath.as_uri()+"?mode=ro", uri=True, timeout=3)) as db:
            db.execute("BEGIN")
            eligible = ready(db, plan, time.time())
        if mode or not eligible:
            return 1 if mode and not eligible else 0
        eligibility = time.monotonic()
        if not seq:
            sys.path.insert(0, str(root))
            from creeperman import recall_offline as lane
            import requests
        if Path(lane.__file__).resolve() != root/"creeperman/recall_offline.py":
            raise ValueError("unexpected OCR worker")
        if inbox.resolve(strict=True) != inbox or not inbox.is_dir():
            raise ValueError("unsafe inbox")
        with (root/"lock").open("a+b") as handle:
            try:
                lock(handle)
            except BlockingIOError:
                return 0
            if not active() or not resources(root):
                return 0
            with closing(sqlite3.connect(dbpath.as_uri()+"?mode=rw", uri=True)) as db:
                with requests.Session() as session:
                    transport = RoundTransport(lane, session)
                    try:
                        tasks = guarded(db, plan, lambda: active() and not (root/'pause').exists())
                        result = lane.run(db, inbox, tasks, labels, 24, 215, get=transport.get, delay=0)
                    finally:
                        transport.settle()
                    result['transport'] = transport.metrics()
                    result['transport']['startup'] = dict(
                        verification_s=round(verified-start, 4),
                        readiness_s=round(eligibility-verified, 4),
                        imports_lock_s=round(transport.start-eligibility, 4),
                        total_s=round(transport.start-start, 4))
                    seq += 1
                    result['transport']['resident'] = dict(version='az-resident-v1', pid=os.getpid(), round=seq)
            result.update(plan_rows=len(plan), plan_seal=seal, scheduler=SCHEDULER)
            tmp = root/"last.tmp"
            tmp.write_bytes(lane.encode(result))
            os.replace(tmp, root/"last.json")
            print(json.dumps(result), flush=True)
        # Release the verified plan before rebuilding it. Never sleep with a lock or transaction.
        del plan, labels, tasks
        if result.get('hold') or result.get('state') or not result.get('attempted'):
            return 0


def main():
    import fcntl
    if len(sys.argv) not in (2, 3) or sys.argv[2:] not in ([], ["--check"], ["--verify"]):
        raise ValueError("unexpected arguments")
    pin = sha256(Path(__file__).read_bytes()).hexdigest()
    return resident(Path.cwd(), sys.argv[1], sys.argv[2] if len(sys.argv) == 3 else '',
                    lambda f: fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB),
                    lambda: current(DROP, pin), watchdog)


if __name__ == "__main__":
    sys.exit(main())
