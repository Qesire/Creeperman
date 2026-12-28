"""Local Worker refusals before another grant's GET. No network or real sleeps."""
import io
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from threading import Barrier, Event
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest

from d140_support import Fleet, cdx, responses
from test_d140_directory_feed import EDUCATION, RULES, setup
from test_d140_publication import enabled, reserve
from creeperman.d140 import channels, directory_feed, request_clock
from creeperman.d140.acquire import Acquisition, Stop
from creeperman.d140.common import database, decode, uid
from creeperman.d140.frontier import Frontier
from creeperman.d140.worker import Worker, _Progress


@pytest.fixture(autouse=True)
def mono(monkeypatch):
    now = [20.]
    monkeypatch.setattr(request_clock, "time", SimpleNamespace(monotonic=lambda: now[0]))
    monkeypatch.setattr(request_clock, "_holds", {})
    monkeypatch.setattr(request_clock, "_earliest", float("inf"))
    return now


def lane(opener, *, controller="https://hub.test", provider="p", lease=None,
         clock=lambda: 3599., persist=lambda c: None, local_cooldown=None):
    if isinstance(controller, str):
        # Different slots use separate clients wrapped in Calls.
        controller = channels.Calls(SimpleNamespace(url=urlsplit(controller)), None)
    if not lease:
        grant = dict(source_url="https://archive.example.org/doc", provider=provider,
                     windowed=True, attempt_id=uid(), interval_s=0, expires_at=clock()+60,
                     requests_max=2, bytes_max=2048, feedback=dict(rate=0, delay=1, robots=0))
        lease = dict(grant=grant, lease_until=grant["expires_at"])
    worker = SimpleNamespace(frontier=controller, clock=clock, http_memory=None, parse_gate=None)
    cost = dict(requests=0, bytes=0, unknown=False, elapsed_ms=1)
    return Acquisition(lease, cost, persist, agent="test", timeout=1, clock=clock, opener=opener,
                       sleep=lambda dt: pytest.fail(f"blocked a lane for {dt}s"),
                       progress=_Progress(worker, lease, cost), local_cooldown=local_cooldown)


def get(tx):
    return tx.get(tx.url, io.BytesIO(), 1)[0]


def refuse(tx):
    with pytest.raises(Stop, match="^service_backoff_") as stopped:
        tx.authorize(tx.url)
    return stopped.value.reason


@pytest.mark.parametrize("headers, delay", [
    ({}, 30), ({"Retry-After": "0"}, 30), ({"Retry-After": "2"}, 2),
    ({"Retry-After": "2", "RateLimit-Remaining": "0", "RateLimit-Reset": "90"}, 90),
])
def test_accepted_but_unavailable_rules_pause_only_the_affected_provider(mono, headers, delay):
    source = lane(responses((202, headers, b"")))
    assert refuse(source) == "service_backoff_202"
    assert source.cost["requests"] == 1 and source.cost["retry_after_s"] == delay
    peer = lane(responses())
    with pytest.raises(Stop, match="^peer_backoff_"):
        peer.authorize(peer.url)
    assert peer.cost["requests"] == 0
    assert get(lane(responses((200, {}, b"x")), provider="other")) == 200
    mono[0] += source.cost["retry_after_s"]
    assert get(lane(responses((200, {}, b"x")))) == 200


@pytest.mark.parametrize("status,headers,delay", [
    (429, {"Retry-After": "300"}, 300), (503, {}, 30), (403, {}, 3600),
    (429, {"RateLimit-Remaining": "0", "RateLimit-Reset": "120", "Retry-After": "40"}, 120),
    (429, {"RateLimit-Remaining": "0", "RateLimit-Reset": "7"}, 7),
    (429, {"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "3609"}, 10),
    (429, {"X-RateLimit-Remaining": "1", "RateLimit-Remaining": "0", "RateLimit-Reset": "48"}, 48),
    (200, {"Retry-After": "13"}, 13), (200, {"RateLimit-Remaining": "0"}, 30),
])
def test_worker_lanes_share_refusals_by_controller_and_provider_across_windows(
        mono, status, headers, delay):
    healthy = responses(*[(200, {}, b"x")] * 3)
    held = lane(responses())
    source = lane(responses((status, headers, b"")))
    refuse(source)
    for peer in (held, lane(responses(), clock=lambda: 3601., controller="https://hub.test:443/")):
        with pytest.raises(Stop, match="^peer_backoff_" + source.grant["attempt_id"] + "$"):
            get(peer)
        assert peer.cost["requests"] == 0 and not peer.cost["unknown"]
        assert "retry_after_s" not in peer.cost and "last_status" not in peer.cost
    assert get(lane(healthy, provider="q")) == 200
    assert get(lane(healthy, controller="https://hub.test:444")) == 200
    mono[0] += delay - .1
    with pytest.raises(Stop, match="^peer_backoff_"):
        get(lane(responses()))
    mono[0] += .1
    assert get(lane(healthy)) == 200
    assert not request_clock._holds


@pytest.mark.parametrize("when", ["journal", "dial"])
def test_recheck_after_predebit_and_before_wire_without_charging_unsent_request(when):
    origin = lane(responses((503, {}, b"")))
    journal = []

    def persist(cost):
        journal.append((cost["requests"], cost["unknown"]))
        if when == "journal" and cost["unknown"]:
            refuse(origin)

    @contextmanager
    def dial(*args, check_deadline):
        assert when == "dial"
        refuse(origin)
        check_deadline()
        pytest.fail("sent GET after a refusal during connection setup")
        yield

    sibling = lane(dial, persist=persist)
    with pytest.raises(Stop, match="^peer_backoff_"):
        get(sibling)
    assert journal == [(1, True), (0, False)]
    assert sibling.cost["pace"]["complete"] is False
    assert origin.cost["requests"] == 1


def test_inflight_response_is_preserved_and_shorter_hold_cannot_shorten_longer_one(mono):
    origin = lane(responses((429, {"Retry-After": "75"}, b"")))

    @contextmanager
    def opened(*args):
        refuse(origin)
        with responses((503, {}, b""))(*args) as response:
            yield response

    sibling = lane(opened)
    assert refuse(sibling) == "service_backoff_503"
    assert sibling.cost["requests"] == 1 and sibling.cost["retry_after_s"] == 30
    mono[0] += 31
    with pytest.raises(Stop, match=origin.grant["attempt_id"]):
        get(lane(responses()))
    mono[0] += 44
    assert get(lane(responses((200, {}, b"x")), provider="q")) == 200
    assert not request_clock._holds


def test_parallel_openers_share_feedback_before_refusal_is_journaled():
    both_connecting = Barrier(2, timeout=3)
    feedback = Event()
    sibling_done = Event()

    @contextmanager
    def accepting(*args):
        both_connecting.wait()
        with responses((429, {"Retry-After": "300"}, b""))(*args) as response:
            yield response

    def persist(cost):
        if not cost["unknown"]:
            feedback.set()
            assert sibling_done.wait(3)

    @contextmanager
    def connecting(*args, check_deadline):
        both_connecting.wait()
        assert feedback.wait(3)
        check_deadline()
        pytest.fail("GET started before the original 429 report was submitted")
        yield

    with ThreadPoolExecutor(2) as pool:
        source = pool.submit(refuse, lane(accepting, persist=persist))
        sibling = pool.submit(get, lane(connecting))
        try:
            with pytest.raises(Stop, match="^peer_backoff_"):
                sibling.result(timeout=4)
        finally:
            sibling_done.set()
        assert source.result(timeout=4) == "service_backoff_429"


def test_no_cross_talk_to_unscoped_or_serial_acquisitions_and_no_expiry_override():
    wall = [3599.]
    peer = lane(responses(), clock=lambda: wall[0])
    refuse(lane(responses((503, {"Retry-After": "300"}, b""))))
    wall[0] += 60
    with pytest.raises(Stop, match="^grant_expired$"):
        get(peer)
    grant, controller = peer.grant, SimpleNamespace(url=urlsplit("https://hub.test"))
    assert request_clock.peer_guard(grant, None) is None
    assert request_clock.peer_guard(dict(grant, windowed=False), controller) is None
    assert request_clock.peer_guard(dict(grant, requests_max=0), controller) is None
    assert request_clock.peer_guard(dict(grant, outlet={"exit": "dedicated"}), controller) is None


def test_unavailable_local_clock_halts_before_send_and_legacy_grants_skip_lookup():
    def check():
        return None

    tx = lane(responses(), local_cooldown=check)
    with pytest.raises(Stop, match="provider_clock_unavailable"):
        get(tx)
    assert tx.cost["requests"] == 0 and not tx.cost["unknown"]
    del tx.grant["windowed"]
    legacy = lane(responses((200, {}, b"x")), lease=tx.lease, local_cooldown=check)
    assert get(legacy) == 200


@pytest.mark.parametrize("report", ["verified", "early", "unrelated", "uncertain", "rollover", "unsent"])
def test_frontier_accounts_robots_but_does_not_repeat_verified_pressure(tmp_path, report):
    f = enabled(Fleet(tmp_path), claimants=["w"])
    if report == "rollover":
        f.now = 10799.
    for i in range(2):
        f.enqueue(cdx(f"page{i}.org"), f"page{i}", online=True)
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE origin_windows SET width=4")
        db.execute("UPDATE tasks SET failures=1")

    def claim(slot, response):
        request = f.claim(stream=dict(slot=slot, unlinked=[]))
        lease, = f.central.claim_batch("w", request)["tasks"]
        return lane(responses(response), controller=f.central, clock=f.clock, lease=lease)

    origin = claim(0, (429, {"Retry-After": "15"}, b""))
    rules = b"User-agent: *\nAllow: /\n"
    sibling = claim(1, (200, {"Content-Type": "text/plain"}, rules))
    if report != "unsent":
        sibling.authorize(sibling.url)
    first = refuse(origin)
    with pytest.raises(Stop, match="peer_backoff_") as stopped:
        get(sibling)
    assert sibling.cost["pace"]["complete"] is False
    if report == "unsent":
        assert sibling.cost["requests"] == sibling.cost["bytes"] == 0
    else:
        assert sibling.cost["requests"] == 1 and sibling.cost["bytes"] == len(rules)
        assert sibling.cost["last_status"] == 200
    reason = stopped.value.reason
    if report == "unrelated":
        reason = "peer_backoff_" + uid()
    if report == "uncertain":
        sibling.cost["unknown"] = True

    def send(tx, reason):
        body = f.box.prepare_report(tx.lease, "retry", reason, tx.cost)
        receipt = f.central.report_batch("w", body)
        assert f.central.report_batch("w", body) == receipt

    f.now += 1
    if report == "rollover":
        # A different worker acquired a new accounting-window reservation
        # before the refusal reached the controller.
        assert reserve(f, "new_window")
    if report != "early":
        send(origin, first)
    f.now += 2
    send(sibling, reason)
    if report == "early":
        send(origin, first)
    with database(f.central.path) as db:
        p = db.execute("SELECT * FROM providers").fetchone()
        charges = {"uncertain": (3, sibling.grant["bytes_max"]), "unsent": (1, 0),
                   "rollover": (2, sibling.grant["bytes_max"])}
        assert (p["requests"], p["bytes"]) == charges.get(report, (2, len(rules)))
        assert p["next_epoch"] == f.now + (15 if report == "early" else 13)
        assert tuple(db.execute("SELECT width, pressure FROM origin_windows").fetchone()) == (2, 1)
        task = db.execute("SELECT * FROM tasks WHERE task_id=?", (sibling.lease["task_id"],)).fetchone()
        assert task["state"] == "DEFERRED"
        if report in ("verified", "rollover", "unsent"):
            assert task["failures"] == 1 and task["not_before"] == p["next_epoch"]
        else:
            assert task["failures"] == 2 and task["not_before"] == f.now + 60


def directory(tmp_path, mono):
    _, previous, opts = setup(tmp_path/"base")
    previous.close()
    opts["providers"]["education"]["adaptive"] = {"initial_s": 1}
    opts["publisher"]["parallel"] = ["education"]
    hub = Frontier(tmp_path/"parallel", data_kind="recorded", clock=lambda: 10000 + mono[0], **opts)
    worker = Worker(previous.box, hub, clock=hub.clock, opener=responses())
    assert worker.tick()["state"] == "waiting"
    with database(hub.path, write=True) as db:
        db.execute("UPDATE origin_windows SET width=4")
        item = directory_feed.candidates("education", EDUCATION)[0]
        hub.register(db, directory_feed.prepare(hub, "education", "education", item))
    return hub, worker


@pytest.mark.parametrize("when", ["after_rules", "before_send"])
def test_index_observes_remote_worker_refusal_without_rpc_or_second_pressure(tmp_path, mono, when):
    hub, worker = directory(tmp_path, mono)
    worker.frontier = SimpleNamespace(url=urlsplit("https://hub.test"), claim_batch=hub.claim_batch,
                                      report_batch=hub.report_batch)
    worker.opener = responses(RULES, (503, {"Retry-After": "9"}, b""))

    def interrupt():
        assert worker.tick()["reason"] == "service_backoff_503"
        mono[0] += 2

    @contextmanager
    def opening(url, agent, timeout, *, check_deadline):
        if url.endswith("/robots.txt"):
            with responses(RULES)(url, agent, timeout) as stream:
                yield stream
            if when == "after_rules":
                interrupt()
        else:
            assert when == "before_send"
            interrupt()
            check_deadline()
            pytest.fail("index sent during cooldown")

    index = directory_feed.Index(hub, tmp_path/"indexes", "education", "education", opener=opening)
    assert index.read(acquire=True) is None
    assert index.wait_reason == "cooldown" and index.wait == 7
    assert not index.snapshot.exists() and not index.review.exists() and not index.journal.exists()
    with database(hub.path) as db:
        reason, raw = db.execute("SELECT reason,cost FROM discovery_attempts").fetchone()
        cost = decode(raw)
        assert reason == "cooldown" and cost["requests"] == 1 and not cost["unknown"]
        assert "retry_after_s" not in cost and cost["pace"]["complete"] is False
        assert tuple(db.execute("SELECT width,pressure FROM origin_windows").fetchone()) == (2, 1)
        p = db.execute("SELECT * FROM providers WHERE provider='education'").fetchone()
        assert p["requests"] == 3 and p["next_epoch"] == hub.clock()+7
    mono[0] += 7
    index.opener = responses(RULES, (200, {}, EDUCATION))
    assert index.read(acquire=True) == EDUCATION
    index.opener = responses()
    assert index.read(acquire=True) == EDUCATION


@pytest.mark.parametrize("invalid", [None, "owner", "lane", "late"])
def test_direct_worker_sees_index_refusal_before_opening_original(tmp_path, mono, invalid):
    hub, worker = directory(tmp_path, mono)
    index = directory_feed.Index(hub, tmp_path/"indexes", "education", "education",
                                 opener=responses((429, {"Retry-After": "7"}, b"")))

    @contextmanager
    def opening(url, agent, timeout):
        assert url.endswith("/robots.txt")
        with responses(RULES)(url, agent, timeout) as stream:
            yield stream
        assert index.read(acquire=True) is None
        assert index.wait_reason == "service_backoff_429"
        if invalid:
            with database(hub.path, write=True) as db:
                db.execute({"owner": "UPDATE discovery_attempts SET node_id='a'",
                            "lane": "UPDATE discovery_attempts SET lane='catalog'",
                            "late": "UPDATE discovery_attempts SET reported=expires"}[invalid])

    worker.opener = opening
    result = worker.tick()
    assert result["state"] == "retry" and result["reason"].startswith("peer_backoff_")
    assert result["cost"]["requests"] == 1 and "retry_after_s" not in result["cost"]
    with database(hub.path) as db:
        assert tuple(db.execute("SELECT width,pressure FROM origin_windows").fetchone()) == (2, 1)
        p = db.execute("SELECT * FROM providers WHERE provider='education'").fetchone()
        assert p["requests"] == 2 and p["next_epoch"] == hub.clock()+7
        failures, retry = db.execute("SELECT failures,not_before FROM tasks").fetchone()
        assert (failures, retry) == ((1, hub.clock()+30) if invalid else (0, hub.clock()+7))


@pytest.mark.parametrize("first", ["index", "original"])
@pytest.mark.parametrize("last_status", [200, 503])
def test_simultaneous_index_and_download_share_one_window_cut(tmp_path, mono, first, last_status):
    """Both final GETs have already started when the first refusal arrives."""
    hub, worker = directory(tmp_path, mono)
    fast = responses(RULES, (429, {"Retry-After": "12"}, b""))

    @contextmanager
    def outstanding(url, agent, timeout):
        if url.endswith("/robots.txt"):
            with responses(RULES)(url, agent, timeout) as stream:
                yield stream
            return
        mono[0] += 1
        if first == "index":
            assert index.read(acquire=True) is None
            assert index.wait_reason == "service_backoff_429"
        else:
            assert worker.tick()["reason"] == "service_backoff_429"
        mono[0] += 1
        late = (503, {"Retry-After": "60"}, b"") if last_status == 503 else (
            200, {"Content-Type": "text/html"}, EDUCATION)
        with responses(late)(url, agent, timeout) as stream:
            yield stream

    index = directory_feed.Index(hub, tmp_path/"indexes", "education", "education",
                                 opener=fast if first == "index" else outstanding)
    worker.opener = outstanding if first == "index" else fast
    if first == "index":
        result = worker.tick()
        assert result["state"] == ("retry" if last_status == 503 else "complete")
    else:
        assert index.read(acquire=True) == (None if last_status == 503 else EDUCATION)
    with database(hub.path) as db:
        assert tuple(db.execute("SELECT width,pressure,credit FROM origin_windows").fetchone()) == (2, 1, 0)
        p = db.execute("SELECT * FROM providers WHERE provider='education'").fetchone()
        assert p["requests"] == 4
        assert p["next_epoch"] == hub.clock() + (60 if last_status == 503 else 11)
        assert not db.execute("SELECT 1 FROM origin_grants").fetchone()


def test_redirected_pending_robots_zero_retry_does_not_spin(mono):
    source = lane(responses((301, {"Location": "/foo/robots.txt"}, b""),
                            (202, {"Retry-After": "0"}, b"")))
    assert refuse(source) == "service_backoff_202"
    assert source.cost["requests"] == 2 and source.cost["retry_after_s"] == 30
    with pytest.raises(Stop, match="^source_http_202$"):
        get(lane(responses((202, {}, b"")), provider="other"))


def test_cold_fleet_probes_once_then_reopens_measured_window(tmp_path, mono):
    """Reproduce a restart with 15 learned slots and no fresh robots response."""
    from test_d140_waves import release_body

    nodes = ("w", "peer", "third")
    f = enabled(Fleet(tmp_path, nodes=nodes), claimants=list(nodes))
    for i in range(18):
        f.enqueue(cdx(f"page{i}.org"), f"page{i}", online=True)
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE origin_windows SET width=15,peak=15")
        db.execute("UPDATE provider_feedback SET updated=?,observations=100", (f.now-626,))

    def wave():
        def claim(n):
            return f.central.claim_batch(n, f.claim(n, available_outbox_bytes=20 << 20))
        with ThreadPoolExecutor(3) as pool:
            replies = list(pool.map(claim, nodes*5))
        return [t for r in replies for t in r["tasks"]]

    first, = wave()
    tx = lane(responses((429, {"Retry-After": "12"}, b"")), controller=f.central,
              clock=f.clock, lease=first)
    reason = refuse(tx)
    assert reason == "service_backoff_429" and tx.cost["requests"] == 1
    f.now += 1
    mono[0] += 1
    with database(f.central.path) as db:
        owner = db.execute("SELECT node_id FROM attempts").fetchone()[0]
    reply = f.box.prepare_report(first, "retry", reason, tx.cost)
    reply["node_id"] = owner
    f.central.report_batch(owner, reply)
    with database(f.central.path) as db:
        assert db.execute("SELECT requests FROM providers").fetchone()[0] == 1
        assert tuple(db.execute("SELECT width,pressure FROM origin_windows").fetchone()) == (7, 1)
    f.now += 11
    assert not wave()
    f.now += 1
    probe, = wave()
    with database(f.central.path) as db:
        owner = db.execute("SELECT node_id FROM attempts WHERE attempt_id=?", (probe["attempt_id"],)).fetchone()[0]
    f.now += 1
    released = f.central.claim_batch(owner, f.claim(owner, limit=0, renew=release_body(probe)))
    assert released["renewal"]["active"]
    # Do not wait for parsing, a second timeout or the final report.
    assert len(wave()) == 7


def test_cold_probe_leaves_other_origins_open_and_lost_probe_cannot_freeze_its_peers(tmp_path):
    from test_d140_cross_origin import setup as origins
    from test_d140_provider_rounds import stock, take

    f = origins(tmp_path)
    stock(f)
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE provider_feedback SET updated=? WHERE provider='provider'", (f.now-626,))
    assert take(f, limit=4) == ["provider", "other", "other", "other"]
    assert take(f, "peer", limit=3) == ["other"] * 3
    f.now += f.central.limits.timeout
    assert take(f, limit=3) == ["provider", "other", "other"]
    with database(f.central.path) as db:
        assert db.execute("SELECT count(*) FROM origin_grants WHERE provider='provider'").fetchone()[0] == 2
        assert db.execute("SELECT requests FROM providers WHERE provider='provider'").fetchone()[0] == 4
