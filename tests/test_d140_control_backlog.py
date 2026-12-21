"""Controller admission must not reset queued peers at the socket ceiling."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
import socket
import threading

from creeperman.d140 import transport
from creeperman.d140.common import DEFAULT_LIMITS
from test_d140_direct import TOKEN
from test_d140_intake_overlap import cohort


@contextmanager
def serving(tmp_path):
    fixture, intake, *_ = cohort(tmp_path, 1)
    limits = replace(DEFAULT_LIMITS, connections=1, timeout=4)
    with transport.Server(("127.0.0.1", 0), TOKEN, frontier=fixture.central,
                          intake=intake, limits=limits) as server:
        thread = threading.Thread(target=server.serve_forever, args=(.02,))
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join(3)
            assert not thread.is_alive()


def test_queued_peer_survives_busy_handler_and_has_no_task_side_effect(tmp_path):
    with serving(tmp_path) as server:
        with ThreadPoolExecutor(2) as pool:
            assert server.slots.acquire(blocking=False)
            try:
                arrived = threading.Event()
                def request():
                    with socket.create_connection(server.server_address, timeout=2) as conn:
                        conn.sendall(b"POST /v1/claim_batch HTTP/1.0\r\nContent-Length: 2\r\n\r\n{}")
                        arrived.set()
                        return conn.recv(1024)
                result = pool.submit(request)
                assert arrived.wait(1)
                assert not threading.Event().wait(.26)
                assert not result.done()
            finally:
                server.slots.release()
            assert b"401" in result.result(2)


def test_backlog_does_not_block_shutdown(tmp_path):
    with serving(tmp_path) as server:
        assert server.slots.acquire(blocking=False)
        with socket.create_connection(server.server_address, timeout=2) as conn:
            conn.sendall(b"GET / HTTP/1.0\r\n\r\n")
            with ThreadPoolExecutor(1) as pool:
                pool.submit(server.shutdown).result(1)
        server.slots.release()
