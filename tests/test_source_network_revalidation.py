"""HTTP robots revalidation must finish the source operation that requested it.

Small isolated SQLite/HTTP fixtures exercise the permit API and its real host
clock. No production source, body, credential or network address is contacted.
"""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading

import pytest

from creeperman.source_network import NetworkGate
from creeperman.sqlite_runtime import connect
from test_source_network import resolver


ORIGIN = "https://records.example.org"
ALLOW = b"User-agent: *\nAllow: /\nDisallow: /private/\n"


def gate_at(tmp_path, now, fetch, *, interval=2):
    return NetworkGate(None, tmp_path / "queue.sqlite", interval=interval,
                       user_agent="Creeperman-Robots-Fixture/1.0", fetch=fetch,
                       resolver=resolver, clock=lambda: now[0])


def request(gate, number, *, path=None, origin=ORIGIN):
    url = origin + (path or f"/files/{number}.tar.gz")
    owner = {"worker": f"worker-{number}", "token": f"lease-{number}",
             "request_id": f"synthetic-request-{number}"}
    gate.bind_source(owner["token"], owner["worker"], url)
    return url, owner


def granted(gate, now, url, owner, *, attempts=12):
    replies = []
    for _ in range(attempts):
        reply = gate.permit(url, **owner)
        replies.append(reply)
        if reply["allowed"]:
            return reply
        assert reply.get("retryable", True), replies
        now[0] += max(.001, reply["wait_seconds"])
    pytest.fail(f"source never acquired a permit: {replies}")


def finish(gate, grant, owner, *, status=200, headers=None, body=b"abc"):
    return gate.record(grant["permit_id"], owner["worker"], owner["token"], status,
                       headers or {}, len(body), hashlib.sha256(body).hexdigest())


def receipts(gate):
    with closing(connect(gate.queue_db)) as db:
        return [dict(row) for row in db.execute("SELECT * FROM source_network_permits ORDER BY rowid")]


def conditions(headers):
    return {k.lower(): v for k, v in (headers or {}).items()
            if k.lower() in ("if-none-match", "if-modified-since")}


@pytest.mark.parametrize("cache_control", [
    "max-age=0, must-revalidate", "no-cache", "no-store", "max-age=1",
])
def test_short_freshness_finishes_same_source_request_after_pacing_and_restart(tmp_path, cache_control):
    now, calls = [1_000_000.0], []

    def fetch(url, headers=None):
        calls.append((url, conditions(headers)))
        return 200, {"cache-control": cache_control, "etag": '"synthetic-v1"'}, ALLOW

    gate = gate_at(tmp_path, now, fetch)
    url, owner = request(gate, "first")
    first = gate.permit(url, **owner)
    assert not first["allowed"] and first["wait_seconds"] == 2
    assert calls == [(ORIGIN + "/robots.txt", {})]
    gate.close()
    # The source's validation phase is a durable request decision, not a new
    # shared HTTP freshness lifetime or only an in-memory worker optimization.
    replacement = gate_at(tmp_path, now, fetch)
    now[0] += first["wait_seconds"]
    source = granted(replacement, now, url, owner)
    assert source["url"] == url and len(calls) == 1
    assert [(r["kind"], r["started"]) for r in receipts(replacement)] == [
        ("robots", 1_000_000.0), ("source", 1_000_002.0)]
    finish(replacement, source, owner)


def test_next_independent_request_revalidates_and_304_preserves_disallow_and_metadata(tmp_path):
    now, calls = [1_000_000.0], []
    modified = "Wed, 02 Dec 2026 12:00:00 GMT"

    def fetch(url, headers=None):
        calls.append((url, conditions(headers)))
        if len(calls) == 1:
            return 200, {"cache-control": "max-age=0, must-revalidate",
                         "etag": '"synthetic-v1"', "last-modified": modified}, ALLOW
        return 304, {"etag": '"synthetic-v1"'}, b""

    gate = gate_at(tmp_path, now, fetch)
    first_url, first = request(gate, "first")
    finish(gate, granted(gate, now, first_url, first), first)
    second_url, second = request(gate, "second")
    finish(gate, granted(gate, now, second_url, second), second)
    assert len(calls) == 2
    assert calls[-1][1] == {"if-none-match": '"synthetic-v1"', "if-modified-since": modified}
    now[0] += 2
    denied_url, denied_owner = request(gate, "denied", path="/private/secret.tar.gz")
    denied = gate.permit(denied_url, **denied_owner)
    assert denied["reason"] == "robots_disallowed" and not denied["retryable"]
    # 304 omitted Cache-Control and Last-Modified; the existing cache policy
    # and validators must survive, and its empty payload must not allow all.
    assert len(calls) == 3 and calls[-1][1] == calls[-2][1]
    assert [(r["kind"], r["http_status"]) for r in receipts(gate)] == [
        ("robots", 200), ("source", 200), ("robots", 304), ("source", 200), ("robots", 304)]


def test_missing_optional_request_id_does_not_reintroduce_zero_ttl_starvation(tmp_path):
    now, calls = [1_000_000.0], []

    def fetch(url, headers=None):
        calls.append(url)
        return 200, {"cache-control": "max-age=0"}, ALLOW

    gate = gate_at(tmp_path, now, fetch)
    url, owner = request(gate, "compatibility")
    owner.pop("request_id")
    finish(gate, granted(gate, now, url, owner), owner)
    assert calls == [ORIGIN + "/robots.txt"]


def test_lost_source_permit_reply_replays_same_request_without_new_robots_work(tmp_path):
    now, calls = [1_000_000.0], []

    def fetch(url, headers=None):
        calls.append(url)
        return 200, {"cache-control": "max-age=0", "etag": '"v1"'}, ALLOW

    gate = gate_at(tmp_path, now, fetch)
    url, owner = request(gate, "lost-reply")
    original = granted(gate, now, url, owner)
    gate.close()
    now[0] += 2
    replacement = gate_at(tmp_path, now, fetch)
    replay = granted(replacement, now, url, owner)
    assert replay["permit_id"] == original["permit_id"] and replay["recovered"]
    assert calls == [ORIGIN + "/robots.txt"]
    assert len([r for r in receipts(gate) if r["kind"] == "source"]) == 1
    finish(replacement, replay, owner)


def test_empty_200_entity_is_valid_for_its_matching_304(tmp_path):
    now, calls = [1_000_000.0], []

    def fetch(url, headers=None):
        calls.append(conditions(headers))
        return (200 if len(calls) == 1 else 304), {
            "cache-control": "max-age=0", "etag": '"empty-but-existing-entity"'}, b""

    gate = gate_at(tmp_path, now, fetch)
    for number in range(2):
        url, owner = request(gate, number)
        finish(gate, granted(gate, now, url, owner), owner)
    assert calls == [{}, {"if-none-match": '"empty-but-existing-entity"'}]
    assert [(r["kind"], r["http_status"]) for r in receipts(gate)] == [
        ("robots", 200), ("source", 200), ("robots", 304), ("source", 200)]


def test_no_store_is_used_for_current_operation_without_later_conditional_reuse(tmp_path):
    now, calls = [1_000_000.0], []

    def fetch(url, headers=None):
        calls.append(conditions(headers))
        return 200, {"cache-control": "no-store", "etag": '"must-not-be-reused"'}, ALLOW

    gate = gate_at(tmp_path, now, fetch)
    for number in range(2):
        url, owner = request(gate, number)
        finish(gate, granted(gate, now, url, owner), owner)
    assert calls == [{}, {}]
    assert len([r for r in receipts(gate) if r["kind"] == "source"]) == 2
    with closing(connect(gate.queue_db)) as db:
        # Immutable transfer receipts may retain a digest, but no reusable
        # response body or validator may survive this no-store response.
        assert db.execute("SELECT count(*) FROM source_network_bodies").fetchone()[0] == 0
        state = db.execute("SELECT sha256 FROM source_network_robots WHERE origin=?", (ORIGIN,)).fetchone()
        assert state[0] is None
        metadata = db.execute("SELECT headers FROM source_network_robots_http WHERE origin=?", (ORIGIN,)).fetchone()[0]
        assert "must-not-be-reused" not in metadata


def test_abandoned_standalone_ready_request_does_not_reserve_future_host_slots_forever(tmp_path):
    now, calls = [1_000_000.0], []

    def fetch(url, headers=None):
        calls.append(url)
        return 200, {"cache-control": "max-age=0", "etag": '"v1"'}, ALLOW

    gate = gate_at(tmp_path, now, fetch)
    abandoned_url, abandoned = request(gate, "abandoned")
    first = gate.permit(abandoned_url, **abandoned)
    assert not first["allowed"] and first["wait_seconds"] == 2
    now[0] += 2
    next_url, next_owner = request(gate, "next")
    waiting = gate.permit(next_url, **next_owner)
    assert not waiting["allowed"] and calls == [ORIGIN + "/robots.txt"]
    # There is no queue lease in this compatibility fixture. A vanished
    # caller's last-seen timeout eventually lets a later caller validate.
    now[0] = 1_000_121.0
    finish(gate, granted(gate, now, next_url, next_owner), next_owner)
    assert len(calls) == 2
    assert [r["url"] for r in receipts(gate) if r["kind"] == "source"] == [next_url]


def test_expired_real_lease_no_longer_blocks_another_source_ready_to_validate(tmp_path):
    from creeperman.source_queue import SourceQueue
    from relevance_fixtures import target_task

    now, calls = [1_000_000.0], []

    def fetch(url, headers=None):
        calls.append(url)
        return 200, {"cache-control": "max-age=0", "etag": '"v1"'}, ALLOW

    with closing(SourceQueue(tmp_path / "hub", lease_seconds=5, clock=lambda: now[0])) as queue:
        abandoned_url = ORIGIN + "/files/abandoned.urls"
        queue.enqueue(target_task({"source_id": "abandoned", "source_url": abandoned_url,
                                  "origin_family": "synthetic-fixture", "format": "urls"}))
        lease = queue.claim("gone-worker", 1, ["urls"], "synthetic-pull")["items"][0]
        gate = NetworkGate(None, queue.path, interval=2, fetch=fetch,
                           resolver=resolver, clock=lambda: now[0])
        abandoned = {"token": lease["token"], "worker": "gone-worker", "request_id": "abandoned-request"}
        gate.bind_source(abandoned["token"], abandoned["worker"], abandoned_url)
        assert not gate.permit(abandoned_url, **abandoned)["allowed"]
        now[0] += 2
        next_url, next_owner = request(gate, "live")
        assert not gate.permit(next_url, **next_owner)["allowed"]
        assert len(calls) == 1
        # The expired queue lease must stop blocking immediately, even though
        # its robots check was seen less than 120 seconds ago.
        now[0] += 4
        finish(gate, granted(gate, now, next_url, next_owner), next_owner)
        assert now[0] < 1_000_120 and len(calls) == 2
        assert [r["url"] for r in receipts(gate) if r["kind"] == "source"] == [next_url]


def test_expired_validation_can_recover_existing_permit_after_restart(tmp_path):
    now, calls = [1_000_000.0], []

    def fetch(url, headers=None):
        calls.append((url, conditions(headers)))
        return (200 if len(calls) == 1 else 304), {"cache-control": "max-age=0", "etag": '"v1"'}, ALLOW if len(calls) == 1 else b""

    gate = gate_at(tmp_path, now, fetch)
    url, owner = request(gate, "lost-old-reply")
    original = granted(gate, now, url, owner)
    gate.close()
    now[0] += 86401
    replacement = gate_at(tmp_path, now, fetch)
    recovered = granted(replacement, now, url, owner)
    assert recovered["permit_id"] == original["permit_id"] and recovered["recovered"]
    assert calls == [(ORIGIN + "/robots.txt", {}),
                     (ORIGIN + "/robots.txt", {"if-none-match": '"v1"'})]
    assert len([r for r in receipts(replacement) if r["kind"] == "source"]) == 1
    finish(replacement, recovered, owner)


def test_future_visit_window_does_not_block_another_paths_new_validation(tmp_path):
    now, calls = [10 * 86400.0], []  # 00:00 UTC, before the first policy window.

    def fetch(url, headers=None):
        calls.append(url)
        raw = ALLOW + b"Visit-time: 0100-0200\n" if len(calls) == 1 else ALLOW
        return 200, {"cache-control": "max-age=0", "etag": f'"v{len(calls)}"'}, raw

    gate = gate_at(tmp_path, now, fetch)
    future_url, future = request(gate, "future")
    blocked = gate.permit(future_url, **future)
    assert blocked["reason"] == "robots_visit_window" and blocked["wait_seconds"] == 3600
    next_url, next_owner = request(gate, "ready")
    # This later request is entitled to revalidation. The upstream has changed
    # its policy since the first request's check; that request must not hold a
    # host slot until its old window starts an hour later.
    finish(gate, granted(gate, now, next_url, next_owner), next_owner)
    assert len(calls) == 2 and now[0] < 10 * 86400 + 3600
    assert [r["url"] for r in receipts(gate) if r["kind"] == "source"] == [next_url]


def test_unsolicited_304_cannot_turn_missing_robots_entity_into_allow_all(tmp_path):
    now = [1_000_000.0]
    gate = gate_at(tmp_path, now, lambda url, headers=None: (304, {"etag": '"unknown"'}, b""))
    url, owner = request(gate, "first")
    response = gate.permit(url, **owner)
    assert not response["allowed"] and response["wait_seconds"] > 0
    assert not any(r["kind"] == "source" for r in receipts(gate))


def test_304_with_different_strong_etag_cannot_validate_previous_entity(tmp_path):
    now, calls = [1_000_000.0], []

    def fetch(url, headers=None):
        calls.append(conditions(headers))
        if len(calls) == 1:
            return 200, {"cache-control": "max-age=0", "etag": '"previous"'}, ALLOW
        return 304, {"etag": '"unrelated-representation"'}, b""

    gate = gate_at(tmp_path, now, fetch)
    url, owner = request(gate, "first")
    finish(gate, granted(gate, now, url, owner), owner)
    now[0] += 2
    url, owner = request(gate, "unrelated")
    denied = gate.permit(url, **owner)
    assert not denied["allowed"] and denied["wait_seconds"] > 0
    assert calls[-1] == {"if-none-match": '"previous"'}
    assert len([r for r in receipts(gate) if r["kind"] == "source"]) == 1


@pytest.mark.parametrize("old_etag,new_etag,accepted", [
    ('W/"v1"', 'W/"v1"', True),
    ('"v1"', 'W/"v1"', True),
    ('W/"v1"', '"v1"', False),
])
def test_304_etag_strength_does_not_upgrade_an_unverified_weak_entity(tmp_path, old_etag, new_etag, accepted):
    now, calls = [1_000_000.0], []

    def fetch(url, headers=None):
        calls.append(conditions(headers))
        if len(calls) == 1:
            return 200, {"cache-control": "max-age=0", "etag": old_etag}, ALLOW
        return 304, {"etag": new_etag}, b""

    gate = gate_at(tmp_path, now, fetch)
    first_url, first = request(gate, "first")
    finish(gate, granted(gate, now, first_url, first), first)
    now[0] += 2
    next_url, next_owner = request(gate, "next")
    if accepted:
        finish(gate, granted(gate, now, next_url, next_owner), next_owner)
    else:
        blocked = gate.permit(next_url, **next_owner)
        assert not blocked["allowed"] and blocked["wait_seconds"] > 0
        # Inspect the retained decision as well as the paced reply: a merely
        # paced permit could still have accepted the wrong 304 representation.
        now[0] += blocked["wait_seconds"]
        assert not gate.permit(next_url, **next_owner)["allowed"]
    assert calls[1] == {"if-none-match": old_etag}
    assert len([r for r in receipts(gate) if r["kind"] == "source"]) == (2 if accepted else 1)


@pytest.mark.parametrize("matches", [True, False])
def test_last_modified_only_revalidation_requires_the_matching_entity(tmp_path, matches):
    now, calls = [1_000_000.0], []
    modified = "Wed, 02 Dec 2026 12:00:00 GMT"

    def fetch(url, headers=None):
        calls.append(conditions(headers))
        if len(calls) == 1:
            return 200, {"cache-control": "max-age=0", "last-modified": modified}, ALLOW
        return 304, {"last-modified": modified if matches else "Thu, 03 Dec 2026 12:00:00 GMT"}, b""

    gate = gate_at(tmp_path, now, fetch)
    url, owner = request(gate, "first")
    finish(gate, granted(gate, now, url, owner), owner)
    now[0] += 2
    url, owner = request(gate, "second")
    if matches:
        finish(gate, granted(gate, now, url, owner), owner)
    else:
        denied = gate.permit(url, **owner)
        assert not denied["allowed"] and denied["wait_seconds"] > 0
    assert calls == [{}, {"if-modified-since": modified}]
    assert len([r for r in receipts(gate) if r["kind"] == "source"]) == (2 if matches else 1)


def test_changed_full_robots_response_replaces_old_allow_rules(tmp_path):
    now, calls = [1_000_000.0], []

    def fetch(url, headers=None):
        calls.append(conditions(headers))
        raw = ALLOW if len(calls) == 1 else b"User-agent: *\nDisallow: /\n"
        return 200, {"cache-control": "max-age=0", "etag": f'"v{len(calls)}"'}, raw

    gate = gate_at(tmp_path, now, fetch)
    url, owner = request(gate, "first")
    finish(gate, granted(gate, now, url, owner), owner)
    now[0] += 2
    url, owner = request(gate, "new")
    reply = gate.permit(url, **owner)
    assert reply["reason"] == "robots_disallowed"
    assert calls[-1]["if-none-match"] == '"v1"'
    assert len([r for r in receipts(gate) if r["kind"] == "source"]) == 1


def test_in_progress_same_origin_validation_is_shared_by_registered_waiters(tmp_path):
    now, calls = [1_000_000.0], []
    entered, complete = threading.Event(), threading.Event()

    def fetch(url, headers=None):
        calls.append(url)
        if len(calls) == 1:
            entered.set()
            assert complete.wait(5)
        return 200, {"cache-control": "max-age=0, must-revalidate", "etag": '"v1"'}, ALLOW

    gate = gate_at(tmp_path, now, fetch)
    one_url, one = request(gate, "one")
    two_url, two = request(gate, "two")
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(gate.permit, one_url, **one)
        try:
            assert entered.wait(5)
            second = gate.permit(two_url, **two)
            assert not second["allowed"]
        finally:
            complete.set()
        assert not future.result(timeout=5)["allowed"]
    # Both source requests existed while the single validation was in flight.
    # They share its result but still consume separate, properly paced slots.
    now[0] += 2
    late_url, late = request(gate, "late")
    assert not gate.permit(late_url, **late)["allowed"]
    assert calls == [ORIGIN + "/robots.txt"], "a new robots fetch took the ready sources' next host slot"
    first_grant = granted(gate, now, one_url, one)
    finish(gate, first_grant, one)
    second_grant = granted(gate, now, two_url, two)
    finish(gate, second_grant, two)
    assert calls == [ORIGIN + "/robots.txt"]
    source_starts = [r["started"] for r in receipts(gate) if r["kind"] == "source"]
    assert source_starts == [1_000_002.0, 1_000_004.0]
    finish(gate, granted(gate, now, late_url, late), late)
    assert calls == [ORIGIN + "/robots.txt"] * 2


def test_robots_retry_after_blocks_source_until_successful_revalidation(tmp_path):
    now, calls = [1_000_000.0], []

    def fetch(url, headers=None):
        calls.append((now[0], conditions(headers)))
        if len(calls) == 2:
            return 429, {"retry-after": "7"}, b"temporarily rate limited"
        return 200, {"cache-control": "max-age=0, must-revalidate", "etag": '"v1"'}, ALLOW

    gate = gate_at(tmp_path, now, fetch)
    first_url, first = request(gate, "first")
    finish(gate, granted(gate, now, first_url, first), first)
    now[0] += 2
    url, owner = request(gate, "retry")
    denied = gate.permit(url, **owner)
    assert not denied["allowed"] and denied["wait_seconds"] == 7
    now[0] += 6
    again = gate.permit(url, **owner)
    assert not again["allowed"] and again["wait_seconds"] == 1 and len(calls) == 2
    now[0] += 1
    finish(gate, granted(gate, now, url, owner), owner)
    assert len(calls) == 3
    source = [r for r in receipts(gate) if r["kind"] == "source"]
    assert len(source) == 2 and source[-1]["started"] >= calls[1][0] + 7


def test_conditional_validators_do_not_cross_a_changed_robots_redirect_target(tmp_path):
    now, calls = [1_000_000.0], []
    round_number = [0]

    def fetch(url, headers=None):
        conditional = conditions(headers)
        calls.append((url, conditional))
        if url == ORIGIN + "/robots.txt":
            assert conditional == {}
            round_number[0] += 1
            return 302, {"location": "/policy-v1.txt" if round_number[0] == 1 else "/policy-v2.txt",
                         "cache-control": "max-age=0"}, b""
        if url.endswith("/policy-v1.txt"):
            assert conditional == {}
            return 200, {"cache-control": "max-age=0", "etag": '"old-target"'}, ALLOW
        assert url.endswith("/policy-v2.txt") and conditional == {}
        return 200, {"cache-control": "max-age=0", "etag": '"new-target"'}, ALLOW

    gate = gate_at(tmp_path, now, fetch)
    for number in range(2):
        url, owner = request(gate, number)
        finish(gate, granted(gate, now, url, owner), owner)
    assert [url for url, _ in calls] == [ORIGIN + "/robots.txt", ORIGIN + "/policy-v1.txt",
                                       ORIGIN + "/robots.txt", ORIGIN + "/policy-v2.txt"]


@contextmanager
def local_http(handler):
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .01})
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        thread.join(timeout=5)
        server.server_close()
        assert not thread.is_alive()


def test_real_http_fetcher_sends_validator_and_source_bytes_can_follow_zero_ttl_robots(tmp_path, monkeypatch):
    from http.client import HTTPConnection
    now, requests = [1_000_000.0], []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            requests.append((self.path, self.headers.get("If-None-Match")))
            if self.path == "/robots.txt":
                body = ALLOW if self.headers.get("If-None-Match") is None else b""
                self.send_response(200 if body else 304)
                self.send_header("ETag", '"real-http-fixture"')
                self.send_header("Cache-Control", "max-age=0, must-revalidate")
                self.send_header("Content-Type", "text/plain")
            else:
                body = b"synthetic source bytes"
                self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with local_http(Handler) as server:
        origin = f"http://robots.example.test:{server.server_port}"
        gate = NetworkGate(None, tmp_path / "queue.sqlite", interval=2, clock=lambda: now[0])
        # This one fixture deliberately points the production transport at its
        # local HTTP server. Production public-address checking is unchanged.
        monkeypatch.setattr(gate, "_dns", lambda url: ["127.0.0.1"])
        for number in range(2):
            url, owner = request(gate, number, origin=origin)
            grant = granted(gate, now, url, owner)
            connection = HTTPConnection("127.0.0.1", server.server_port, timeout=5)
            try:
                connection.request("GET", f"/files/{number}.tar.gz")
                with connection.getresponse() as response:
                    body = response.read()
                    assert response.status == 200 and body == b"synthetic source bytes"
                finish(gate, grant, owner, body=body)
            finally:
                connection.close()
    assert requests == [("/robots.txt", None), ("/files/0.tar.gz", None),
                        ("/robots.txt", '"real-http-fixture"'), ("/files/1.tar.gz", None)]
