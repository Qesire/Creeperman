"""Single-flight archive pipeline. Ready metadata can use the prior body hold."""
import time


class StageGate:
    """A single caller. From one response to the next request of the same kind
    keep at least gap seconds. A failed edition enforces a full global gap.
    Only after confirmed delivery may the next ready metadata start early.
    """

    def __init__(self, now=time.monotonic, sleep=time.sleep, gap=3.0, interval=7.5):
        if gap < 3 or interval < 2 * gap:
            raise ValueError("invalid request interval")
        self.now, self.sleep = now, sleep
        self.gap, self.interval = gap, interval
        self.meta_at = self.body_at = self.full_at = float('-inf')
        self.last = None
        self.sleep_s = self.early_s = 0.0
        self.early = self.holds = 0

    def _wait(self, when):
        remaining = when - self.now()
        if remaining > 0:
            self.sleep(remaining)
            self.sleep_s += remaining

    def begin(self, metadata, deadline):
        when = max(self.full_at, self.meta_at if metadata else self.body_at)
        if metadata and max(when, self.now()) >= deadline:
            return False
        self._wait(when)
        if metadata and self.now() >= deadline:
            return False
        return True

    def request(self, metadata, fn, *args):
        start = self.now()
        if metadata:
            self.meta_at = start + self.interval
        try:
            return fn(*args)
        finally:
            end = self.now()
            self.last = end
            if metadata:
                covered = max(0., min(end, self.body_at) - start)
                self.early += int(covered > 0)
                self.early_s += covered
                self.meta_at = max(self.meta_at, end + self.gap)
            else:
                self.body_at = end + self.gap

    def finish(self, delivered):
        if self.last is None:
            return
        self.holds += 1
        if not delivered:
            self.full_at = self.last + self.gap
        self.last = None

    def close(self):
        if self.holds:
            self._wait(max(self.full_at, self.body_at))
        return dict(early_metadata=self.early, early_seconds=round(self.early_s, 5),
                    spacing_s=round(self.sleep_s, 5), editions=self.holds)


def measured_archive_get(ocr, session, url, limit, samples, clock=time.monotonic):
    """Return identical bounded bytes. Avoid logging URLs, bodies or signed locations."""
    from urllib.parse import urljoin
    phase = 'm' if '/metadata/' in url else 'b'
    for _ in range(6):
        if not ocr.allowed(url):
            raise ValueError('archive only')
        session.cookies.clear()
        start = clock()
        headers_at = first = None
        code = count = 0
        outcome = 'error'
        try:
            with session.get(url, timeout=(6, 20), stream=True, allow_redirects=False,
                             headers={'User-Agent': 'PeriodicalHistory/1.0'}) as r:
                headers_at = clock()
                code = r.status_code
                if code in (301, 302, 303, 307, 308):
                    url = urljoin(url, r.headers['Location'])
                    outcome = 'redirect'
                    continue
                if code != 200:
                    raise ocr.Status(code)
                if int(r.headers.get('Content-Length') or 0) > limit:
                    raise ValueError('too large')
                buf = bytearray()
                for part in r.iter_content(65536):
                    if first is None and part:
                        first = clock()
                    count += len(part)
                    if count > limit:
                        raise ValueError('too large')
                    buf.extend(part)
                outcome = 'read'
                return bytes(buf)
        finally:
            # [phase, HTTP, ms to headers, ms to first decoded chunk, total ms, decoded bytes, outcome]
            samples.append([phase, code, None if headers_at is None else round(1000*(headers_at-start)),
                            None if first is None else round(1000*(first-start)),
                            round(1000*(clock()-start)), count, outcome])
    raise ValueError('redirect limit')
