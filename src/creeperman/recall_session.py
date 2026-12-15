"""One bounded transport for a serial OCR round. No document or cookie cache."""
import time
from urllib.parse import urljoin


class RoundTransport:
    def __init__(self, lane, session, *, now=time.monotonic, sleep=time.sleep):
        self.lane, self.session = lane, session
        self.now, self.sleep = now, sleep
        self.last = None
        self.waited = self.network = 0.0
        self.calls = self.redirects = self.received = 0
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
        if url.startswith('https://archive.org/metadata/'):
            self.settle()
        started = self.now()
        try:
            for _ in range(6):
                if not self.lane.allowed(url):
                    raise ValueError('archive only')
                self.session.cookies.clear()
                self.calls += 1
                with self.session.get(url, timeout=(6, 20), stream=True, allow_redirects=False,
                                      headers={'User-Agent': 'PeriodicalHistory/1.0'}) as resp:
                    if resp.status_code in (301, 302, 303, 307, 308):
                        self.redirects += 1
                        url = urljoin(url, resp.headers['Location'])
                        continue
                    if resp.status_code != 200:
                        raise self.lane.Status(resp.status_code)
                    if int(resp.headers.get('Content-Length') or 0) > limit:
                        raise ValueError('too large')
                    buf = bytearray()
                    for part in resp.iter_content(65536):
                        self.received += len(part)
                        if len(buf) + len(part) > limit:
                            raise ValueError('too large')
                        buf.extend(part)
                    return bytes(buf)
            raise ValueError('redirect limit')
        finally:
            self.last = self.now()
            self.network += self.last - started

    def metrics(self):
        elapsed = self.now() - self.start
        return dict(requests=self.calls, redirects=self.redirects, body_bytes=self.received,
                    round_s=round(elapsed, 3), network_s=round(self.network, 3),
                    spacing_s=round(self.waited, 3),
                    other_s=round(elapsed - self.waited - self.network, 3))
