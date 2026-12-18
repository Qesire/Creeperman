"""Opt-in event telemetry. No raw lease IDs, request URLs or response data."""
import hashlib
import json
import logging
import os
from pathlib import Path
import time

def fingerprint(v):
    return hashlib.sha256(str(v).encode()).hexdigest()[:20] if v else None

def emit(event, **values):
    root = os.environ.get('CREEPERMAN_TRACE_DIR')
    if not root:
        directory = Path(__file__).resolve().parents[2] / 'd122-events'
        if not directory.is_dir():
            return
        root = str(directory)
    try:
        row = dict(event=event, at=time.time(), pid=os.getpid(), **values)
        for key in ('token', 'job', 'pull', 'permit', 'request', 'cursor', 'prior_cursor', 'etag'):
            if key in row:
                row[key] = fingerprint(row[key])
        data = (json.dumps(row, separators=(',', ':')) + '\n').encode()
        path = Path(root) / ('trace-%s-%d.jsonl' % (time.strftime('%Y%m%d%H', time.gmtime()), os.getpid()))
        fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT | getattr(os, 'O_NOFOLLOW', 0), 0o600)
        try:
            if os.write(fd, data) != len(data):
                raise OSError('short trace write')
        finally:
            os.close(fd)
    except (OSError, ValueError, TypeError):
        logging.getLogger(__name__).warning('trace record unavailable: %s', event)

class ResponseMeter:
    """Time response headers and buffer delivery without changing read sizes."""
    def __init__(self, start):
        self.start = start
        self.headers = self.first = self.last = None
        self.read_seconds = 0.0

    def observe(self, data, begin):
        now = time.monotonic()
        self.read_seconds += now - begin
        if data:
            self.first = self.first or now
            self.last = now

    def fields(self):
        return {'headers_s': None if self.headers is None else self.headers - self.start,
                'first_block_s': None if self.first is None else self.first - self.start,
                'last_block_s': None if self.last is None else self.last - self.start,
                'body_read_s': self.read_seconds}
