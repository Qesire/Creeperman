"""Non-owning binary views for the existing sequential source adapters."""
from contextlib import contextmanager
import gzip
import io


MAX_HEADER_BYTES = 64 * 1024


class BorrowedReader(io.RawIOBase):
    """Let an adapter close its wrapper without closing the producer stream."""

    def __init__(self, stream):
        super().__init__()
        self.stream = stream

    def readable(self):
        return True

    def readinto(self, target):
        self._checkClosed()
        data = self.stream.read(len(target))
        if data is None:
            raise BlockingIOError("source parser requires a blocking input stream")
        target[:len(data)] = data
        return len(data)


@contextmanager
def opened(path, mode="rb", *, stream=None, encoding=None, errors=None):
    """Open a completed path or borrow an already decompressed forward stream."""
    if stream is None:
        opener = gzip.open if path.suffix == ".gz" else open
        options = {} if "b" in mode else {"encoding": encoding or "utf-8", "errors": errors or "strict"}
        with opener(path, mode, **options) as result:
            yield result
    else:
        with io.BufferedReader(BorrowedReader(stream)) as binary:
            if "b" in mode:
                yield binary
            else:
                with io.TextIOWrapper(binary, encoding=encoding or "utf-8", errors=errors or "strict") as text:
                    yield text

def read_header_block(stream, limit=MAX_HEADER_BYTES):
    """Read only the bounded header envelope, preserving its terminating line."""
    chunks = []
    remaining = limit
    while True:
        line = stream.readline(remaining + 1)
        if not line:
            return b"".join(chunks), ["missing_mime_header_terminator"]
        if len(line) > remaining:
            chunks.append(line[:remaining])
            return b"".join(chunks), ["mime_header_limit_exceeded"]
        chunks.append(line)
        if line in (b"\n", b"\r\n"):
            return b"".join(chunks), []
        remaining -= len(line)
