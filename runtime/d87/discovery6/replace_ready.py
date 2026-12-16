"""Publish a completed file even if a Windows reader briefly denies deletion."""
import os
import time


WAITS = (.005, .010, .020, .040, .080, .160, .320, .640)


def replace_ready(staged, destination):
    """Retry only the rename. Keep the old destination and staged bytes on failure."""
    for delay in (*WAITS, None):
        try:
            os.replace(staged, destination)
            return
        except OSError as exc:
            # A live handle lacking FILE_SHARE_DELETE can produce any of these.
            # Persistent ACL errors are reported to the caller on the last try.
            if delay is None or getattr(exc, 'winerror', None) not in (5, 32, 33):
                raise
            time.sleep(delay)
